import { create, fromBinary, toBinary } from "@bufbuild/protobuf";
import { FieldMaskSchema, timestampFromDate } from "@bufbuild/protobuf/wkt";
import { Code } from "@connectrpc/connect";
import { memoServiceClient } from "@/connect";
import { uploadWithSpec } from "@/lib/attachment-upload";
import { getErrorMessage, hasConnectCode } from "@/lib/error";
import { extractMemoTags } from "@/lib/memo-ast";
import { AttachmentSchema, UploadAttachmentSpecSchema } from "@/types/proto/api/attachment_service_pb";
import { type Memo, MemoSchema } from "@/types/proto/api/memo_service_pb";
import { MUTATION_OUTBOX_STORE, OUTBOX_FILES_STORE, patchInStore, withStore, withTransaction } from "./db";
import { LOCAL_WRITE_STORES, prepareFile, removeUnusedFiles, requireFiles } from "./drafts";
import { attachmentNameOf, type OutboxError, type OutboxFile, type QueuedFile, readOutboxFile } from "./outbox";
import { classifyFailure, MAX_UNCLEAR_ATTEMPTS } from "./outbox-drain";
import { releasePendingFile, setPendingFile } from "./pending-files";
import { getReachability, onReachable } from "./reachability";

/**
 * Durable, coalescing offline mutation queue for updates and deletes on
 * existing server memos. Each record carries an `idempotencyKey` (sent via the
 * `Idempotency-Key` header) and a `clientWriteTime` for Last-Write-Wins (LWW)
 * reconciliation without conflict prompts.
 */

export type MutationKind = "update" | "delete";

export interface MutationOutboxRecord {
  /** Resource name of the target memo, e.g. `memos/abc123`. */
  memoName: string;
  user: string;
  kind: MutationKind;
  order: number;
  idempotencyKey: string;
  clientWriteTime: number;
  patchBytes?: Uint8Array;
  updateMask?: string[];
  files?: OutboxFile[];
  state: "queued" | "rejected";
  attempts: number;
  lastError?: OutboxError;
}

const CHANNEL_NAME = "memos-mutation-outbox";
const LOCK_NAME = "memos-mutation-outbox-drain";
const RETRY_BASE_DELAY_MS = 2_000;
const RETRY_MAX_DELAY_MS = 60_000;
const MUTATION_STORES = [...LOCAL_WRITE_STORES, MUTATION_OUTBOX_STORE];

const FIELD_OF_PATH: Record<string, keyof Memo> = {
  content: "content",
  visibility: "visibility",
  space: "space",
  pinned: "pinned",
  state: "state",
  location: "location",
  attachments: "attachments",
  relations: "relations",
  create_time: "createTime",
  update_time: "updateTime",
};

let records: MutationOutboxRecord[] = [];
let currentUser: string | undefined;
let available = false;
let loading: Promise<void> | undefined;
let lastOrder = 0;
let snapshot: MutationOutboxRecord[] = [];
const listeners = new Set<() => void>();
let channel: BroadcastChannel | null | undefined;
let draining = false;
let drainTimer: ReturnType<typeof setTimeout> | undefined;

export interface MutationDrainHandlers {
  onUpdated: (memo: Memo) => void | Promise<void>;
  onDeleted: (memoName: string) => void | Promise<void>;
}

let drainHandlers: MutationDrainHandlers = {
  onUpdated: () => undefined,
  onDeleted: () => undefined,
};

function newIdempotencyKey(): string {
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
    return crypto.randomUUID();
  }
  return `idem-${Date.now()}-${Math.random().toString(36).slice(2, 12)}`;
}

function rebuildSnapshot() {
  snapshot = records.filter((r) => r.user === currentUser).sort((a, b) => a.order - b.order);
  for (const listener of listeners) listener();
}

function getChannel(): BroadcastChannel | null {
  if (channel !== undefined) return channel;
  try {
    channel = new BroadcastChannel(CHANNEL_NAME);
    channel.onmessage = () => void reloadMutationOutbox();
  } catch {
    channel = null;
  }
  return channel;
}

/** Registers Android Chrome Background Sync when available so queued changes flush on reconnect. */
export function registerBackgroundSync(): void {
  if (typeof navigator === "undefined" || !("serviceWorker" in navigator)) return;
  void navigator.serviceWorker.ready
    .then((reg) => {
      const syncManager = (reg as ServiceWorkerRegistration & { sync?: { register: (tag: string) => Promise<void> } }).sync;
      return syncManager?.register("memos-outbox-sync");
    })
    .catch(() => undefined);
}

async function readAll(): Promise<MutationOutboxRecord[]> {
  const all = (await withStore<MutationOutboxRecord[]>(MUTATION_OUTBOX_STORE, "readonly", (store) => store.getAll())) ?? [];
  return all.sort((a, b) => a.order - b.order);
}

async function reloadMutationOutbox() {
  try {
    records = await readAll();
    available = true;
  } catch {
    available = false;
  }
  lastOrder = Math.max(lastOrder, ...records.map((r) => r.order));
  rebuildSnapshot();
}

export function loadMutationOutbox(): Promise<void> {
  loading ??= reloadMutationOutbox().then(() => {
    getChannel();
    if (!available) loading = undefined;
  });
  return loading;
}

export const isMutationOutboxAvailable = (): boolean => available;

export function setMutationOutboxUser(user: string | undefined) {
  if (currentUser === user) return;
  currentUser = user;
  rebuildSnapshot();
}

export function subscribeMutationOutbox(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

export const getMutationOutboxRecords = (): MutationOutboxRecord[] => snapshot;

export function getPendingMutation(memoName: string): MutationOutboxRecord | undefined {
  return snapshot.find((r) => r.memoName === memoName);
}

export function isPendingDelete(memoName: string): boolean {
  return getPendingMutation(memoName)?.kind === "delete";
}

const appliedMemoCache = new WeakMap<Memo, { key: string; result: Memo | null }>();

/** Applies any queued offline update or delete for `memo` on top of its base state. Returns `null` if deleted. */
export function applyPendingMutationToMemo(memo: Memo): Memo | null {
  const record = getPendingMutation(memo.name);
  if (!record) return memo;
  const cached = appliedMemoCache.get(memo);
  if (cached && cached.key === record.idempotencyKey) {
    return cached.result;
  }
  if (record.kind === "delete") {
    appliedMemoCache.set(memo, { key: record.idempotencyKey, result: null });
    return null;
  }
  if (!record.patchBytes || !record.updateMask?.length) return memo;
  const patch = fromBinary(MemoSchema, record.patchBytes);
  const next: Memo = { ...memo };
  const target = next as unknown as Record<string, unknown>;
  const source = patch as unknown as Record<string, unknown>;
  for (const path of record.updateMask) {
    const field = FIELD_OF_PATH[path];
    if (!field) continue;
    target[field] = source[field];
  }
  if (record.updateMask.includes("content")) {
    next.tags = extractMemoTags(next.content);
  }
  next.updateTime = timestampFromDate(new Date(record.clientWriteTime));
  appliedMemoCache.set(memo, { key: record.idempotencyKey, result: next });
  return next;
}

async function storeMutationFiles(files: QueuedFile[]): Promise<OutboxFile[]> {
  if (files.length === 0) return [];
  const stored: OutboxFile[] = [];
  for (const file of files) {
    const prepared = await prepareFile(file.id, file.blob);
    if (prepared) await withStore(OUTBOX_FILES_STORE, "readwrite", (store) => store.put(prepared));
    setPendingFile(attachmentNameOf(file.id), file.blob);
    stored.push({
      id: file.id,
      spec: toBinary(UploadAttachmentSpecSchema, file.spec),
      size: file.blob.size,
      state: "stored",
    });
  }
  return stored;
}

function mergePatchMemo(base: Memo, update: Partial<Memo>, updateMask: string[]): Memo {
  const merged: Memo = { ...base };
  const target = merged as unknown as Record<string, unknown>;
  const source = update as unknown as Record<string, unknown>;
  for (const path of updateMask) {
    const field = FIELD_OF_PATH[path];
    if (!field) continue;
    const val = source[field];
    target[field] = val === undefined && typeof target[field] === "string" ? "" : val;
  }
  return merged;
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
): Promise<MutationOutboxRecord> {
  const now = Date.now();
  const addedFiles = await storeMutationFiles(files);
  lastOrder = Math.max(lastOrder + 1, now);

  const written = await withTransaction<MutationOutboxRecord>(MUTATION_STORES, "readwrite", (tx, done) => {
    const store = tx.objectStore(MUTATION_OUTBOX_STORE);
    const req = store.get(memoName);
    req.onsuccess = () => {
      const existing = req.result as MutationOutboxRecord | undefined;
      if (existing && existing.user === user && existing.kind === "delete") {
        done(existing);
        return;
      }
      const prevPatch = existing?.patchBytes ? fromBinary(MemoSchema, existing.patchBytes) : create(MemoSchema, { name: memoName });
      const mergedPatch = mergePatchMemo(prevPatch, update, updateMask);
      mergedPatch.name = memoName;
      const mergedMask = [...new Set([...(existing?.updateMask ?? []), ...updateMask])];

      const listedAttachments = new Set(mergedPatch.attachments.map((a) => a.name));
      const keptFiles = (existing?.files ?? []).filter(
        (f) => !mergedMask.includes("attachments") || listedAttachments.has(attachmentNameOf(f.id)),
      );
      const droppedFiles = (existing?.files ?? []).filter(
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
        clientWriteTime: now,
        patchBytes: toBinary(MemoSchema, mergedPatch),
        updateMask: mergedMask,
        files: nextFiles.length > 0 ? nextFiles : undefined,
        state: "queued",
        attempts: 0,
        lastError: undefined,
      };
      store.put(record);
      if (droppedFiles.length > 0) {
        removeUnusedFiles(
          tx,
          droppedFiles.map((f) => f.id),
        );
      }
      done(record);
    };
  });

  if (!written) throw new Error("Failed to enqueue memo update");
  records = [...records.filter((r) => r.memoName !== memoName), written].sort((a, b) => a.order - b.order);
  rebuildSnapshot();
  getChannel()?.postMessage("changed");
  registerBackgroundSync();
  requestMutationOutboxDrain();
  return written;
}

/**
 * Queues deletion of an existing server memo. Any pending offline update for
 * the same memo collapses into this delete.
 */
export async function enqueueMemoDelete(user: string, memoName: string): Promise<MutationOutboxRecord> {
  const now = Date.now();
  lastOrder = Math.max(lastOrder + 1, now);

  const written = await withTransaction<MutationOutboxRecord>(MUTATION_STORES, "readwrite", (tx, done) => {
    const store = tx.objectStore(MUTATION_OUTBOX_STORE);
    const req = store.get(memoName);
    req.onsuccess = () => {
      const existing = req.result as MutationOutboxRecord | undefined;
      const record: MutationOutboxRecord = {
        memoName,
        user,
        kind: "delete",
        order: existing?.order ?? lastOrder,
        idempotencyKey: newIdempotencyKey(),
        clientWriteTime: now,
        state: "queued",
        attempts: 0,
        lastError: undefined,
      };
      store.put(record);
      if (existing?.files?.length) {
        removeUnusedFiles(
          tx,
          existing.files.map((f) => f.id),
        );
      }
      done(record);
    };
  });

  if (!written) throw new Error("Failed to enqueue memo delete");
  records = [...records.filter((r) => r.memoName !== memoName), written].sort((a, b) => a.order - b.order);
  rebuildSnapshot();
  getChannel()?.postMessage("changed");
  registerBackgroundSync();
  requestMutationOutboxDrain();
  return written;
}

async function removeMutationRecord(memoName: string, expectedKey?: string): Promise<boolean> {
  const previous = records.find((r) => r.memoName === memoName);
  const kept = await withTransaction<MutationOutboxRecord>(MUTATION_STORES, "readwrite", (tx, done) => {
    const store = tx.objectStore(MUTATION_OUTBOX_STORE);
    const req = store.get(memoName);
    req.onsuccess = () => {
      const stored = req.result as MutationOutboxRecord | undefined;
      if (!stored) return;
      if (expectedKey && stored.idempotencyKey !== expectedKey) {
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
    for (const file of previous.files) releasePendingFile(attachmentNameOf(file.id));
  }
  records = kept ? [...records.filter((r) => r.memoName !== memoName), kept] : records.filter((r) => r.memoName !== memoName);
  rebuildSnapshot();
  getChannel()?.postMessage("changed");
  return !kept;
}

export async function discardMutationOutboxForUser(user: string): Promise<void> {
  for (const r of records.filter((item) => item.user === user)) {
    await removeMutationRecord(r.memoName);
  }
}

async function uploadMutationFiles(record: MutationOutboxRecord): Promise<void> {
  for (const file of record.files ?? []) {
    if (file.state === "uploaded") continue;
    const blob = await readOutboxFile(file.id);
    if (!blob) throw new Error("Pending attachment bytes are missing on this device");
    await uploadWithSpec(fromBinary(UploadAttachmentSpecSchema, file.spec), blob);
    await patchInStore<MutationOutboxRecord>(MUTATION_OUTBOX_STORE, record.memoName, (stored) =>
      stored.files ? { ...stored, files: stored.files.map((f) => (f.id === file.id ? { ...f, state: "uploaded" } : f)) } : undefined,
    );
  }
}

async function sendMutation(record: MutationOutboxRecord): Promise<{ stop: boolean; retryInMs?: number }> {
  const headers = { "Idempotency-Key": record.idempotencyKey };
  const clientWriteTime = timestampFromDate(new Date(record.clientWriteTime));

  try {
    if (record.kind === "delete") {
      await memoServiceClient.deleteMemo(
        {
          name: record.memoName,
          allowMissing: true,
          clientWriteTime,
        },
        { headers },
      );
      await drainHandlers.onDeleted(record.memoName);
      await removeMutationRecord(record.memoName, record.idempotencyKey);
      return { stop: false };
    }

    await uploadMutationFiles(record);
    const patch = record.patchBytes ? fromBinary(MemoSchema, record.patchBytes) : create(MemoSchema, { name: record.memoName });
    patch.name = record.memoName;
    if (patch.attachments.length > 0) {
      patch.attachments = patch.attachments.map(({ name }) => create(AttachmentSchema, { name }));
    }
    const updated = await memoServiceClient.updateMemo(
      {
        memo: patch,
        updateMask: create(FieldMaskSchema, { paths: record.updateMask ?? [] }),
        clientWriteTime,
      },
      { headers },
    );
    await drainHandlers.onUpdated(updated);
    await removeMutationRecord(record.memoName, record.idempotencyKey);
    return { stop: false };
  } catch (error) {
    // Updating a memo that was deleted elsewhere simply removes the obsolete local edit.
    if (record.kind === "update" && hasConnectCode(error, Code.NotFound)) {
      await drainHandlers.onDeleted(record.memoName);
      await removeMutationRecord(record.memoName, record.idempotencyKey);
      return { stop: false };
    }

    const verdict = classifyFailure(error);
    if (verdict.kind === "unreachable") {
      return getReachability() === "online" ? { stop: true, retryInMs: RETRY_BASE_DELAY_MS } : { stop: true };
    }
    if (verdict.kind === "unauthenticated") return { stop: true };
    if (verdict.kind === "wait") return { stop: true, retryInMs: verdict.delayMs ?? RETRY_BASE_DELAY_MS };

    const outboxError: OutboxError = {
      code: Code.Unknown,
      message: getErrorMessage(error),
    };
    if (verdict.kind === "rejected" || record.attempts + 1 >= MAX_UNCLEAR_ATTEMPTS) {
      const updated = await patchInStore<MutationOutboxRecord>(MUTATION_OUTBOX_STORE, record.memoName, (stored) =>
        stored.idempotencyKey === record.idempotencyKey
          ? { ...stored, state: "rejected", attempts: stored.attempts + 1, lastError: outboxError }
          : undefined,
      );
      if (updated) {
        records = [...records.filter((r) => r.memoName !== updated.memoName), updated];
        rebuildSnapshot();
      }
      return { stop: false };
    }
    const nextAttempts = record.attempts + 1;
    const updated = await patchInStore<MutationOutboxRecord>(MUTATION_OUTBOX_STORE, record.memoName, (stored) =>
      stored.idempotencyKey === record.idempotencyKey ? { ...stored, attempts: nextAttempts, lastError: outboxError } : undefined,
    );
    if (updated) {
      records = [...records.filter((r) => r.memoName !== updated.memoName), updated];
      rebuildSnapshot();
    }
    return { stop: true, retryInMs: Math.min(RETRY_BASE_DELAY_MS * 2 ** (nextAttempts - 1), RETRY_MAX_DELAY_MS) };
  }
}

export async function drainMutationOutbox(): Promise<void> {
  if (draining || getReachability() !== "online") return;
  draining = true;
  try {
    const run = async () => {
      await reloadMutationOutbox();
      for (;;) {
        if (getReachability() !== "online") return;
        const next = records.find((r) => r.user === currentUser && r.state === "queued");
        if (!next) return;
        const res = await sendMutation(next);
        if (res.stop) {
          if (res.retryInMs !== undefined) requestMutationOutboxDrain(res.retryInMs);
          return;
        }
      }
    };
    if (typeof navigator !== "undefined" && navigator.locks) {
      await navigator.locks.request(LOCK_NAME, { ifAvailable: true }, async (lock) => {
        if (lock) await run();
      });
    } else {
      await run();
    }
  } finally {
    draining = false;
  }
}

export function requestMutationOutboxDrain(delayMs = 0) {
  clearTimeout(drainTimer);
  drainTimer = setTimeout(() => {
    drainTimer = undefined;
    void drainMutationOutbox();
  }, delayMs);
}

export function startMutationOutboxDrain(handlers: MutationDrainHandlers): () => void {
  drainHandlers = handlers;
  const stopReachable = onReachable(() => requestMutationOutboxDrain());
  const onVisible = () => {
    if (document.visibilityState === "visible") requestMutationOutboxDrain();
  };
  document.addEventListener("visibilitychange", onVisible);
  requestMutationOutboxDrain();
  return () => {
    stopReachable();
    document.removeEventListener("visibilitychange", onVisible);
    clearTimeout(drainTimer);
    drainTimer = undefined;
  };
}

export function resetMutationOutboxForTests() {
  records = [];
  currentUser = undefined;
  available = false;
  loading = undefined;
  lastOrder = 0;
  snapshot = [];
  listeners.clear();
  channel?.close();
  channel = undefined;
  draining = false;
  clearTimeout(drainTimer);
  drainTimer = undefined;
}
