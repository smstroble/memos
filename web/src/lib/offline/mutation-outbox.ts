import { create, fromBinary, toBinary } from "@bufbuild/protobuf";
import { timestampFromDate } from "@bufbuild/protobuf/wkt";
import { extractMemoTags } from "@/lib/memo-ast";
import { UploadAttachmentSpecSchema } from "@/types/proto/api/attachment_service_pb";
import { type Memo, MemoSchema } from "@/types/proto/api/memo_service_pb";
import { MUTATION_OUTBOX_STORE, OUTBOX_FILES_STORE, patchInStore, withStore, withTransaction } from "./db";
import { LOCAL_WRITE_STORES, prepareFile, removeUnusedFiles, requireFiles } from "./drafts";
import { newResourceId } from "./ids";
import { deriveMemoProperty } from "./local-query";
import {
  applyMemoMaskFields,
  attachmentNameOf,
  OTHER_USER_RETENTION_MS,
  type OutboxError,
  type OutboxFile,
  type QueuedFile,
  readOutboxFile,
} from "./outbox";
import { releasePendingFile, setPendingFile } from "./pending-files";
import { estimateServerNowMs, getReachability } from "./reachability";
import { registerBackgroundSync } from "./register-sw";

/**
 * Durable, coalescing offline mutation queue for updates and deletes on
 * existing server memos. Each record carries an `idempotencyKey` (sent via the
 * `Idempotency-Key` header) and a `clientWriteTime` for Last-Write-Wins (LWW)
 * reconciliation without conflict prompts.
 *
 * Network draining and retry scheduling live in `./mutation-outbox-drain.ts`,
 * mirroring the `./outbox.ts` + `./outbox-drain.ts` split.
 */

export type MutationKind = "update" | "delete";

export interface MutationOutboxRecord {
  /** Resource name of the target memo, e.g. `memos/abc123`. */
  memoName: string;
  user: string;
  kind: MutationKind;
  order: number;
  idempotencyKey: string;
  /** Server-aligned epoch ms sent as `client_write_time` for LWW reconciliation. */
  clientWriteTime: number;
  /** Local wall-clock epoch ms when the mutation was queued (for UI settle timers & retention). */
  createdAt?: number;
  patchBytes?: Uint8Array;
  updateMask?: string[];
  files?: OutboxFile[];
  state: "queued" | "rejected";
  attempts: number;
  lastError?: OutboxError;
  /** Earliest epoch ms when this queued record may be retried after transient failure or Retry-After. */
  nextRetryAt?: number;
}

export type MutationBroadcastReason = "work" | "state";
type MutationBroadcastMessage = { type: "changed"; reason: MutationBroadcastReason };

const CHANNEL_NAME = "memos-mutation-outbox";
export const MUTATION_RETRY_KEY_PREFIX = "memos-mutation-retry-after:";

let records: MutationOutboxRecord[] = [];
let currentUser: string | undefined;
let available = false;
let loading: Promise<void> | undefined;
let lastOrder = 0;
let snapshot: MutationOutboxRecord[] = [];
const listeners = new Set<() => void>();
const shownFiles = new Set<string>();
let channel: BroadcastChannel | null | undefined;
let retryDeadline = 0;
let drainRequestHook: (() => void) | undefined;

/** Registers the drain trigger callback from `./mutation-outbox-drain.ts` without creating a circular import. */
export function registerMutationDrainTrigger(trigger: (() => void) | undefined) {
  drainRequestHook = trigger;
}

function mutationRetryStorageKey(user: string): string {
  return `${MUTATION_RETRY_KEY_PREFIX}${user}`;
}

export function getMutationRetryDeadline(user: string | undefined = currentUser): number {
  let stored = 0;
  if (user) {
    try {
      const key = mutationRetryStorageKey(user);
      const raw = Number(localStorage.getItem(key));
      if (Number.isFinite(raw) && raw > 0) {
        if (raw <= Date.now()) {
          localStorage.removeItem(key);
        } else {
          stored = raw;
        }
      }
    } catch {
      // No localStorage available; use in-memory deadline only.
    }
  }
  return Math.max(retryDeadline, stored);
}

export function rememberMutationRetryAfter(delayMs: number, user: string | undefined = currentUser) {
  const until = Date.now() + Math.max(0, delayMs);
  retryDeadline = Math.max(retryDeadline, until);
  if (!user) return;
  try {
    localStorage.setItem(mutationRetryStorageKey(user), String(retryDeadline));
  } catch {
    // Ignore storage write errors.
  }
}

function clearMutationRetryDeadline(user: string | undefined = currentUser) {
  retryDeadline = 0;
  if (!user) return;
  try {
    localStorage.removeItem(mutationRetryStorageKey(user));
  } catch {
    // Ignore storage errors.
  }
}

export function isMutationRecordReady(record: MutationOutboxRecord, now: number, globalWait: number): boolean {
  return Math.max(record.nextRetryAt ?? 0, globalWait) <= now;
}

function newIdempotencyKey(): string {
  return newResourceId();
}

function rebuildSnapshot() {
  snapshot = records.filter((r) => r.user === currentUser).sort((a, b) => a.order - b.order);
  for (const listener of listeners) listener();
}

export type MutationOutboxElsewhereEvent = { removed: string[]; hasQueued: boolean };
const elsewhereListeners = new Set<(event: MutationOutboxElsewhereEvent) => void>();

function postMutationChanged(reason: MutationBroadcastReason) {
  try {
    getChannel()?.postMessage({ type: "changed", reason } satisfies MutationBroadcastMessage);
  } catch {
    // BroadcastChannel may be closed or unavailable.
  }
}

function getChannel(): BroadcastChannel | null {
  if (channel !== undefined) return channel;
  try {
    channel = new BroadcastChannel(CHANNEL_NAME);
    channel.onmessage = (event: MessageEvent<MutationBroadcastMessage | string>) => {
      const reason: MutationBroadcastReason = typeof event.data === "object" && event.data?.reason === "state" ? "state" : "work";
      const user = currentUser;
      const priorNames = new Set(records.filter((r) => r.user === user).map((r) => r.memoName));
      void reloadMutationOutbox().then(() => {
        if (!user || currentUser !== user) return;
        const currentForUser = records.filter((r) => r.user === user);
        const currentNames = new Set(currentForUser.map((r) => r.memoName));
        const removed = [...priorNames].filter((name) => !currentNames.has(name));
        const now = Date.now();
        const globalWait = getMutationRetryDeadline();
        const hasQueued =
          reason !== "state" && currentForUser.some((r) => r.state === "queued" && isMutationRecordReady(r, now, globalWait));
        if (removed.length > 0 || hasQueued) {
          const payload: MutationOutboxElsewhereEvent = { removed, hasQueued };
          for (const listener of elsewhereListeners) listener(payload);
        }
      });
    };
  } catch {
    channel = null;
  }
  return channel;
}

function forgetMutationFiles(files: OutboxFile[] | undefined) {
  for (const file of files ?? []) {
    releasePendingFile(attachmentNameOf(file.id));
    shownFiles.delete(file.id);
  }
}

/** Restores object URLs for queued mutation attachments after a reload or account switch. */
async function showCurrentUserMutationFiles(): Promise<void> {
  const user = currentUser;
  const needed = new Set<string>();
  for (const record of records) {
    if (record.user !== user) continue;
    for (const file of record.files ?? []) needed.add(file.id);
  }
  for (const id of [...shownFiles]) {
    if (!needed.has(id)) {
      releasePendingFile(attachmentNameOf(id), !user);
      shownFiles.delete(id);
    }
  }
  for (const id of needed) {
    if (shownFiles.has(id)) continue;
    let blob: Blob | undefined;
    try {
      blob = await readOutboxFile(id);
    } catch {
      continue;
    }
    if (
      !blob ||
      currentUser !== user ||
      shownFiles.has(id) ||
      !records.some((r) => r.user === user && (r.files ?? []).some((f) => f.id === id))
    ) {
      continue;
    }
    setPendingFile(attachmentNameOf(id), blob);
    shownFiles.add(id);
  }
}

async function readAll(): Promise<MutationOutboxRecord[]> {
  const all = (await withStore<MutationOutboxRecord[]>(MUTATION_OUTBOX_STORE, "readonly", (store) => store.getAll())) ?? [];
  return all.sort((a, b) => a.order - b.order);
}

async function purgeOtherUsers(): Promise<void> {
  const cutoff = Date.now() - OTHER_USER_RETENTION_MS;
  for (const record of records.filter((r) => r.user !== currentUser && (r.createdAt ?? r.clientWriteTime) < cutoff)) {
    clearMutationRetryDeadline(record.user);
    await removeMutationRecord(record.memoName);
  }
}

export async function reloadMutationOutbox() {
  try {
    records = await readAll();
    available = true;
  } catch {
    available = false;
  }
  lastOrder = Math.max(lastOrder, ...records.map((r) => r.order));
  rebuildSnapshot();
  void showCurrentUserMutationFiles();
  if (available && currentUser) void purgeOtherUsers().catch(() => undefined);
}

export function loadMutationOutbox(): Promise<void> {
  loading ??= reloadMutationOutbox().then(() => {
    getChannel();
    if (!available) loading = undefined;
  });
  return loading;
}

export const isMutationOutboxAvailable = (): boolean => available;
export const getMutationOutboxUser = (): string | undefined => currentUser;
export const getAllMutationRecords = (): readonly MutationOutboxRecord[] => records;

/** Shared policy: whether an existing memo mutation is eligible for the durable mutation outbox. */
export function canQueueOfflineMemoMutation(
  user: string | undefined,
  memo: Pick<Memo, "creator"> | undefined,
  updateMask?: readonly string[],
  outboxReady: boolean = available,
): boolean {
  return Boolean(user && outboxReady && (!memo || memo.creator === user) && !updateMask?.includes("space"));
}

/** Shared policy: whether a mutation for `memoName` should route through the mutation outbox now. */
export function shouldRouteMemoMutationOffline(memoName: string): boolean {
  return getReachability() === "unreachable" || Boolean(getPendingMutation(memoName));
}

export function setMutationOutboxUser(user: string | undefined) {
  if (currentUser === user) return;
  currentUser = user;
  retryDeadline = 0;
  rebuildSnapshot();
  void showCurrentUserMutationFiles();
  if (user) void purgeOtherUsers().catch(() => undefined);
}

export function subscribeMutationOutbox(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

/** Notifies when another tab adds, updates, or removes queued mutations for the current user. */
export function subscribeMutationOutboxElsewhere(listener: (event: MutationOutboxElsewhereEvent) => void): () => void {
  elsewhereListeners.add(listener);
  return () => {
    elsewhereListeners.delete(listener);
  };
}

export const getMutationOutboxRecords = (): MutationOutboxRecord[] => snapshot;

export function getPendingMutation(
  memoName: string,
  mutations: readonly MutationOutboxRecord[] = snapshot,
): MutationOutboxRecord | undefined {
  return mutations.find((r) => r.memoName === memoName);
}

export function isPendingDelete(memoName: string, mutations: readonly MutationOutboxRecord[] = snapshot): boolean {
  const pending = getPendingMutation(memoName, mutations);
  return pending?.kind === "delete" && pending.state !== "rejected";
}

/**
 * Returns the minimum `clientWriteTime` (in ms) needed to strictly outrank the
 * server-confirmed `memo.updateTime` under LWW reconciliation. Callers must pass
 * only a server-confirmed base memo (never a locally projected memo).
 */
export function minClientWriteTimeAfter(memo: Memo | undefined): number | undefined {
  if (!memo?.updateTime) return undefined;
  return Number(memo.updateTime.seconds) * 1000 + 1000;
}

const appliedMemoCache = new WeakMap<Memo, { key: string; result: Memo | null }>();

/**
 * Applies any queued offline update or delete for `memo` on top of its base state.
 * Returns `null` if a non-rejected delete is pending. Rejected deletes keep the memo
 * visible so the user can retry or discard the failed deletion.
 */
export function applyPendingMutationToMemo(memo: Memo, mutations: readonly MutationOutboxRecord[] = snapshot): Memo | null {
  const record = mutations.find((r) => r.memoName === memo.name);
  if (!record) return memo;
  const cacheKey = `${record.idempotencyKey}:${record.state}`;
  const cached = appliedMemoCache.get(memo);
  if (cached && cached.key === cacheKey) {
    return cached.result;
  }
  if (record.kind === "delete") {
    const result = record.state === "rejected" ? memo : null;
    appliedMemoCache.set(memo, { key: cacheKey, result });
    return result;
  }
  if (!record.patchBytes || !record.updateMask?.length) return memo;
  const patch = fromBinary(MemoSchema, record.patchBytes);
  const next: Memo = { ...memo };
  // Keep server-confirmed `state` when an archive/restore failed so the memo stays
  // visible in its actual list with its inline Retry/Discard controls instead of vanishing.
  const effectiveMask = record.state === "rejected" ? record.updateMask.filter((field) => field !== "state") : record.updateMask;
  applyMemoMaskFields(next, patch, effectiveMask);
  if (effectiveMask.includes("content")) {
    next.tags = extractMemoTags(next.content);
    next.property = deriveMemoProperty(next.content, next.property);
  }
  if (effectiveMask.includes("update_time") && !patch.updateTime) {
    next.updateTime = timestampFromDate(new Date(record.clientWriteTime));
  }
  appliedMemoCache.set(memo, { key: cacheKey, result: next });
  return next;
}

/** Applies queued offline edits and hides pending deletes across a list of memos. */
export function applyPendingMutations(memos: Memo[], mutations: readonly MutationOutboxRecord[] = snapshot): Memo[] {
  if (memos.length === 0 || mutations.length === 0) return memos;
  const out: Memo[] = [];
  for (const memo of memos) {
    const applied = applyPendingMutationToMemo(memo, mutations);
    if (applied) out.push(applied);
  }
  return out;
}

/**
 * Enriches minimal attachment `{ name }` references from the server-confirmed memo,
 * queues an offline update, and returns the projected memo for immediate UI rendering.
 */
export async function queueMemoUpdateAndProject(params: {
  user: string;
  memoName: string;
  update: Partial<Memo>;
  updateMask: string[];
  confirmed?: Memo;
  files?: QueuedFile[];
}): Promise<Memo> {
  const { user, memoName, updateMask, confirmed, files = [] } = params;
  let updatePatch = params.update;
  if (updatePatch.attachments?.length && confirmed?.attachments?.length) {
    const byName = new Map(confirmed.attachments.map((att) => [att.name, att]));
    updatePatch = {
      ...updatePatch,
      attachments: updatePatch.attachments.map((att) => (!att.type && !att.filename ? (byName.get(att.name) ?? att) : att)),
    };
  }
  const minWriteTimeMs = minClientWriteTimeAfter(confirmed);
  await enqueueMemoUpdate(user, memoName, updatePatch, updateMask, files, minWriteTimeMs);
  const base = confirmed ?? create(MemoSchema, { name: memoName, creator: user });
  return applyPendingMutationToMemo(base) ?? { ...base, ...updatePatch };
}

async function storeMutationFiles(files: QueuedFile[]): Promise<OutboxFile[]> {
  if (files.length === 0) return [];
  const stored: OutboxFile[] = [];
  try {
    for (const file of files) {
      const prepared = await prepareFile(file.id, file.blob);
      if (prepared) await withStore(OUTBOX_FILES_STORE, "readwrite", (store) => store.put(prepared));
      setPendingFile(attachmentNameOf(file.id), file.blob);
      shownFiles.add(file.id);
      stored.push({
        id: file.id,
        spec: toBinary(UploadAttachmentSpecSchema, file.spec),
        size: file.blob.size,
        state: "stored",
      });
    }
  } catch (error) {
    for (const file of files) {
      releasePendingFile(attachmentNameOf(file.id));
      shownFiles.delete(file.id);
    }
    throw error;
  }
  return stored;
}

/**
 * Queues an edit to an existing server memo. Multiple edits to the same memo
 * coalesce into a single durable record preserving the union of edited fields
 * and advancing `clientWriteTime` for LWW sync.
 */
export async function enqueueMemoUpdate(
  user: string,
  memoName: string,
  update: Partial<Memo>,
  updateMask: string[],
  files: QueuedFile[] = [],
  minWriteTimeMs?: number,
): Promise<MutationOutboxRecord> {
  const existingInMemory = records.find((r) => r.memoName === memoName && r.user === user);
  if (existingInMemory?.kind === "delete" && existingInMemory.state !== "rejected") {
    return existingInMemory;
  }

  const now = Date.now();
  const writeTime = Math.max(estimateServerNowMs(), minWriteTimeMs ?? 0);
  const addedFiles = await storeMutationFiles(files);
  lastOrder = Math.max(lastOrder + 1, now);

  let droppedFiles: OutboxFile[] = [];
  let deleteWon = false;
  let written: MutationOutboxRecord | undefined;

  try {
    written = await withTransaction<MutationOutboxRecord>(LOCAL_WRITE_STORES, "readwrite", (tx, done) => {
      const store = tx.objectStore(MUTATION_OUTBOX_STORE);
      const req = store.get(memoName);
      req.onsuccess = () => {
        const rawExisting = req.result as MutationOutboxRecord | undefined;
        // Never merge another user's queued mutation or files into this user's edit.
        const existing = rawExisting?.user === user ? rawExisting : undefined;
        if (existing?.kind === "delete" && existing.state !== "rejected") {
          deleteWon = true;
          if (addedFiles.length > 0) {
            removeUnusedFiles(
              tx,
              addedFiles.map((f) => f.id),
            );
          }
          done(existing);
          return;
        }
        const prevPatch = existing?.patchBytes ? fromBinary(MemoSchema, existing.patchBytes) : create(MemoSchema, { name: memoName });
        const mergedPatch: Memo = { ...prevPatch };
        applyMemoMaskFields(mergedPatch, update, updateMask);
        mergedPatch.name = memoName;
        const mergedMask = [...new Set([...(existing?.updateMask ?? []), ...updateMask])];

        const listedAttachments = new Set(mergedPatch.attachments.map((a) => a.name));
        const keptFiles = (existing?.files ?? []).filter(
          (f) => !mergedMask.includes("attachments") || listedAttachments.has(attachmentNameOf(f.id)),
        );
        droppedFiles = (existing?.files ?? []).filter(
          (f) => mergedMask.includes("attachments") && !listedAttachments.has(attachmentNameOf(f.id)),
        );
        const nextFiles = [...keptFiles, ...addedFiles];

        requireFiles(
          tx,
          addedFiles.map((f) => f.id),
        );

        const record: MutationOutboxRecord = {
          memoName,
          user,
          kind: "update",
          order: existing?.order ?? lastOrder,
          idempotencyKey: newIdempotencyKey(),
          clientWriteTime: Math.max(writeTime, existing?.clientWriteTime ?? 0),
          createdAt: now,
          patchBytes: toBinary(MemoSchema, mergedPatch),
          updateMask: mergedMask,
          files: nextFiles.length > 0 ? nextFiles : undefined,
          state: "queued",
          attempts: 0,
          lastError: undefined,
        };
        store.put(record);
        const cleanupIds = [
          ...droppedFiles.map((f) => f.id),
          ...(rawExisting && rawExisting.user !== user ? (rawExisting.files ?? []).map((f) => f.id) : []),
        ];
        if (cleanupIds.length > 0) removeUnusedFiles(tx, cleanupIds);
        done(record);
      };
    });
  } catch (error) {
    forgetMutationFiles(addedFiles);
    if (addedFiles.length > 0) {
      await withTransaction(LOCAL_WRITE_STORES, "readwrite", (tx) => {
        removeUnusedFiles(
          tx,
          addedFiles.map((f) => f.id),
        );
      }).catch(() => undefined);
    }
    throw error;
  }

  if (deleteWon) {
    forgetMutationFiles(addedFiles);
  } else if (droppedFiles.length > 0) {
    forgetMutationFiles(droppedFiles);
  }

  if (!written) throw new Error("Failed to enqueue memo update");
  publishMutationRecord(written);
  registerBackgroundSync();
  drainRequestHook?.();
  return written;
}

/**
 * Queues deletion of an existing server memo. Any pending offline update for
 * the same memo collapses into this delete.
 */
export async function enqueueMemoDelete(user: string, memoName: string, minWriteTimeMs?: number): Promise<MutationOutboxRecord> {
  const now = Date.now();
  const writeTime = Math.max(estimateServerNowMs(), minWriteTimeMs ?? 0);
  lastOrder = Math.max(lastOrder + 1, now);
  let droppedFiles: OutboxFile[] = [];

  const written = await withTransaction<MutationOutboxRecord>(LOCAL_WRITE_STORES, "readwrite", (tx, done) => {
    const store = tx.objectStore(MUTATION_OUTBOX_STORE);
    const req = store.get(memoName);
    req.onsuccess = () => {
      const rawExisting = req.result as MutationOutboxRecord | undefined;
      const ownExisting = rawExisting?.user === user ? rawExisting : undefined;
      droppedFiles = ownExisting?.files ?? [];
      const record: MutationOutboxRecord = {
        memoName,
        user,
        kind: "delete",
        order: ownExisting?.order ?? lastOrder,
        idempotencyKey: newIdempotencyKey(),
        clientWriteTime: Math.max(writeTime, ownExisting?.clientWriteTime ?? 0),
        createdAt: now,
        state: "queued",
        attempts: 0,
        lastError: undefined,
      };
      store.put(record);
      if (rawExisting?.files?.length) {
        removeUnusedFiles(
          tx,
          rawExisting.files.map((f) => f.id),
        );
      }
      done(record);
    };
  });

  if (droppedFiles.length > 0) forgetMutationFiles(droppedFiles);
  if (!written) throw new Error("Failed to enqueue memo delete");
  publishMutationRecord(written);
  registerBackgroundSync();
  drainRequestHook?.();
  return written;
}

/**
 * Reconciles any stored update mutation for `memoName` after a direct online `UpdateMemo`
 * (such as a Space move) succeeds. Removes fields covered by `committedMask` and discards
 * the record once no un-committed fields remain; when uncommitted fields survive, advances
 * `clientWriteTime` past the online update's server change timestamp so LWW does not drop them.
 */
export async function reconcileMutationAfterOnlineUpdate(
  memoName: string,
  committedMask: readonly string[],
  minWriteTimeMs?: number,
): Promise<void> {
  const user = currentUser;
  if (!user || committedMask.length === 0) return;
  const committed = new Set(committedMask);
  let droppedFiles: OutboxFile[] = [];
  let removed = false;
  let updatedRecord: MutationOutboxRecord | undefined;

  await withTransaction(LOCAL_WRITE_STORES, "readwrite", (tx) => {
    const store = tx.objectStore(MUTATION_OUTBOX_STORE);
    const req = store.get(memoName);
    req.onsuccess = () => {
      const stored = req.result as MutationOutboxRecord | undefined;
      if (!stored || stored.user !== user || stored.kind !== "update") return;
      const remainingMask = (stored.updateMask ?? []).filter((field) => !committed.has(field));
      const hasMeaningfulField = remainingMask.some((field) => field !== "update_time");
      if (!hasMeaningfulField) {
        droppedFiles = stored.files ?? [];
        store.delete(memoName);
        if (droppedFiles.length > 0) {
          removeUnusedFiles(
            tx,
            droppedFiles.map((f) => f.id),
          );
        }
        removed = true;
        return;
      }
      const nextFiles = committed.has("attachments") ? undefined : stored.files;
      if (committed.has("attachments") && stored.files?.length) {
        droppedFiles = stored.files;
        removeUnusedFiles(
          tx,
          droppedFiles.map((f) => f.id),
        );
      }
      updatedRecord = {
        ...stored,
        idempotencyKey: newIdempotencyKey(),
        // Advance clientWriteTime past the online Space move's memo_change_log.changed_ts
        // so surviving uncommitted offline fields are not dropped as stale by server LWW.
        clientWriteTime: Math.max(stored.clientWriteTime, estimateServerNowMs() + 1000, minWriteTimeMs ?? 0),
        updateMask: remainingMask,
        files: nextFiles,
      };
      store.put(updatedRecord);
    };
  });

  if (droppedFiles.length > 0) forgetMutationFiles(droppedFiles);
  if (removed) {
    records = records.filter((r) => !(r.memoName === memoName && r.user === user));
    rebuildSnapshot();
    postMutationChanged("state");
  } else if (updatedRecord) {
    publishMutationRecord(updatedRecord, "state");
    if (updatedRecord.state === "queued") drainRequestHook?.();
  }
}

export function publishMutationRecord(updated: MutationOutboxRecord, reason: MutationBroadcastReason = "work") {
  records = [...records.filter((r) => r.memoName !== updated.memoName), updated].sort((a, b) => a.order - b.order);
  rebuildSnapshot();
  postMutationChanged(reason);
}

export async function removeMutationRecord(
  memoName: string,
  expectedKey?: string,
  expectedUser?: string,
  beforeNotify?: () => void,
): Promise<boolean> {
  const previous = records.find((r) => r.memoName === memoName);
  const kept = await withTransaction<MutationOutboxRecord>(LOCAL_WRITE_STORES, "readwrite", (tx, done) => {
    const store = tx.objectStore(MUTATION_OUTBOX_STORE);
    const req = store.get(memoName);
    req.onsuccess = () => {
      const stored = req.result as MutationOutboxRecord | undefined;
      if (!stored) return;
      if ((expectedKey && stored.idempotencyKey !== expectedKey) || (expectedUser && stored.user !== expectedUser)) {
        done(stored);
        return;
      }
      store.delete(memoName);
      if (stored.files?.length) {
        removeUnusedFiles(
          tx,
          stored.files.map((f) => f.id),
        );
      }
    };
  });
  if (!kept && previous?.files?.length) {
    forgetMutationFiles(previous.files);
  }
  records = kept
    ? [...records.filter((r) => r.memoName !== memoName), kept].sort((a, b) => a.order - b.order)
    : records.filter((r) => r.memoName !== memoName);
  if (!kept) beforeNotify?.();
  rebuildSnapshot();
  postMutationChanged("state");
  return !kept;
}

/** Puts a rejected mutation back into the queued state and triggers a drain. */
export async function retryMutationRecord(memoName: string): Promise<void> {
  const owner = currentUser;
  if (!owner) return;
  clearMutationRetryDeadline(owner);
  const updated = await patchInStore<MutationOutboxRecord>(MUTATION_OUTBOX_STORE, memoName, (stored) =>
    stored.user === owner
      ? {
          ...stored,
          state: "queued",
          attempts: 0,
          lastError: undefined,
          nextRetryAt: undefined,
        }
      : undefined,
  );
  if (updated) publishMutationRecord(updated, "work");
  drainRequestHook?.();
}

/** Discards one queued or rejected mutation record for the current user. */
export async function discardMutationRecord(memoName: string): Promise<void> {
  if (!currentUser) return;
  await removeMutationRecord(memoName, undefined, currentUser);
}

/** Discards every queued mutation belonging to `user`, reading directly from IndexedDB. */
export async function discardMutationOutboxForUser(user: string): Promise<void> {
  clearMutationRetryDeadline(user);
  if (typeof indexedDB === "undefined") {
    for (const r of records.filter((item) => item.user === user)) {
      forgetMutationFiles(r.files);
    }
    records = records.filter((item) => item.user !== user);
    rebuildSnapshot();
    return;
  }
  let all: MutationOutboxRecord[];
  try {
    all = await readAll();
  } catch {
    all = records;
  }
  for (const r of all.filter((item) => item.user === user)) {
    await removeMutationRecord(r.memoName, undefined, user);
  }
}

export function resetMutationOutboxForTests() {
  for (const id of shownFiles) releasePendingFile(attachmentNameOf(id), true);
  shownFiles.clear();
  clearMutationRetryDeadline();
  records = [];
  currentUser = undefined;
  available = false;
  loading = undefined;
  lastOrder = 0;
  snapshot = [];
  listeners.clear();
  elsewhereListeners.clear();
  channel?.close();
  channel = undefined;
}
