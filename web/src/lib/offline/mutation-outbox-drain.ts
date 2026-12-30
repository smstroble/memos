import { create, fromBinary } from "@bufbuild/protobuf";
import { FieldMaskSchema, timestampFromDate } from "@bufbuild/protobuf/wkt";
import { Code, ConnectError } from "@connectrpc/connect";
import { attachmentServiceClient, memoServiceClient } from "@/connect";
import { uploadWithSpec } from "@/lib/attachment-upload";
import { getErrorMessage, hasConnectCode } from "@/lib/error";
import { AttachmentSchema, UploadAttachmentSpecSchema } from "@/types/proto/api/attachment_service_pb";
import { type Memo, MemoSchema } from "@/types/proto/api/memo_service_pb";
import { MUTATION_OUTBOX_STORE, patchInStore, withStore } from "./db";
import {
  getAllMutationRecords,
  getMutationOutboxUser,
  getMutationRetryDeadline,
  getPendingMutation,
  isMutationRecordReady,
  type MutationOutboxRecord,
  publishMutationRecord,
  registerMutationDrainTrigger,
  reloadMutationOutbox,
  rememberMutationRetryAfter,
  removeMutationRecord,
  subscribeMutationOutboxElsewhere,
} from "./mutation-outbox";
import { attachmentNameOf, getPendingMemo, type OutboxError, readOutboxFile } from "./outbox";
import { classifyFailure, LOCK_RETRY_MS, MAX_UNCLEAR_ATTEMPTS, RETRY_BASE_DELAY_MS, RETRY_MAX_DELAY_MS } from "./outbox-drain";
import { getReachability, onReachable } from "./reachability";

/**
 * Network drain engine for queued offline memo updates and deletes.
 * Coordinates cross-tab Web Locks, Retry-After backoffs, deduplicated attachment
 * uploads, LWW + Idempotency-Key replay, and confirmed-deletion probing.
 */

const LOCK_NAME = "memos-mutation-outbox-drain";
const MAX_TIMEOUT_MS = 2_147_483_647;

export interface MutationDrainHandlers {
  onCommitted?: () => void;
  onUpdated: (memo: Memo) => void | Promise<void>;
  onDeleted: (memoName: string) => void | Promise<void>;
}

const NO_HANDLERS: MutationDrainHandlers = {
  onUpdated: () => undefined,
  onDeleted: () => undefined,
};

type SendOutcome = { stop: boolean; retryInMs?: number };

let drainHandlers: MutationDrainHandlers = NO_HANDLERS;
let activeDrain: Promise<void> | undefined;
let rerunRequested = false;
let drainTimer: ReturnType<typeof setTimeout> | undefined;
// Deduplicates concurrent uploads of the same attachment ID between background drain
// and online Space-move saves so neither hits a spurious AlreadyExists race.
const inFlightFileUploads = new Map<string, Promise<void>>();
// Incremented on start and stop so an in-flight drain never invokes handlers or RPCs
// after sign-out or account switch.
let registration = 0;

const isActiveFor = (started: number, user: string) => started === registration && getMutationOutboxUser() === user;

function selectEligibleMutations(user: string): { next?: MutationOutboxRecord; retryDelayMs?: number } {
  // Skip records whose create is still waiting in the create outbox so UpdateMemo/DeleteMemo
  // never races ahead of CreateMemo.
  const eligible = getAllMutationRecords().filter((r) => r.user === user && r.state === "queued" && !getPendingMemo(r.memoName));
  if (eligible.length === 0) return {};
  const now = Date.now();
  const globalWait = getMutationRetryDeadline(user);
  const next = eligible.find((r) => isMutationRecordReady(r, now, globalWait));
  if (next) return { next };
  const soonest = Math.min(...eligible.map((r) => Math.max(r.nextRetryAt ?? 0, globalWait)));
  return { retryDelayMs: Math.max(50, soonest - now) };
}

async function uploadOneMutationFile(record: MutationOutboxRecord, fileId: string, specBytes: Uint8Array): Promise<void> {
  const existingUpload = inFlightFileUploads.get(fileId);
  if (existingUpload) {
    await existingUpload;
    return;
  }
  const uploadPromise = (async () => {
    const blob = await readOutboxFile(fileId);
    if (!blob) throw new ConnectError("Pending attachment bytes are missing on this device", Code.FailedPrecondition);
    try {
      await uploadWithSpec(fromBinary(UploadAttachmentSpecSchema, specBytes), blob);
    } catch (error) {
      if (!hasConnectCode(error, Code.AlreadyExists)) throw error;
      // Another tab or concurrent Space move may have finished uploading this attachment ID;
      // verify ownership via getAttachment before treating it as uploaded.
      const existing = await attachmentServiceClient.getAttachment({ name: attachmentNameOf(fileId) });
      if (existing.creator !== record.user) throw error;
    }
  })();
  inFlightFileUploads.set(fileId, uploadPromise);
  try {
    await uploadPromise;
  } finally {
    inFlightFileUploads.delete(fileId);
  }
}

async function uploadMutationFiles(record: MutationOutboxRecord, isActive: () => boolean): Promise<boolean> {
  for (const file of record.files ?? []) {
    if (file.state === "uploaded") continue;
    if (!isActive()) return false;
    await uploadOneMutationFile(record, file.id, file.spec);
    if (!isActive()) return false;
    const patched = await patchInStore<MutationOutboxRecord>(MUTATION_OUTBOX_STORE, record.memoName, (stored) =>
      stored.user === record.user && stored.idempotencyKey === record.idempotencyKey && stored.files
        ? { ...stored, files: stored.files.map((f) => (f.id === file.id ? { ...f, state: "uploaded" } : f)) }
        : undefined,
    );
    if (patched) publishMutationRecord(patched, "state");
  }
  return isActive();
}

/**
 * Uploads any unuploaded attachment blobs held by a pending mutation for `memoName` before
 * a direct online update (such as a Space move) references those attachment IDs.
 */
export async function uploadPendingMutationFiles(memoName: string): Promise<void> {
  const pending = getPendingMutation(memoName);
  if (!pending || pending.kind !== "update" || !pending.files?.some((f) => f.state !== "uploaded")) return;
  const user = pending.user;
  await uploadMutationFiles(pending, () => getMutationOutboxUser() === user);
}

async function sendDeleteMutation(
  record: MutationOutboxRecord,
  started: number,
  headers: Record<string, string>,
  clientWriteTime: ReturnType<typeof timestampFromDate>,
  notifyCommitted: () => void,
): Promise<SendOutcome> {
  await memoServiceClient.deleteMemo(
    {
      name: record.memoName,
      allowMissing: true,
      clientWriteTime,
    },
    { headers },
  );
  // Reconcile replica/caches BEFORE removing the delete record so the deleted memo never
  // flashes back into the UI while delta sync runs. Always remove the acknowledged delete
  // record in finally so it is not re-sent if reconciliation fails.
  try {
    if (isActiveFor(started, record.user)) {
      await drainHandlers.onDeleted(record.memoName);
    }
  } finally {
    await removeMutationRecord(record.memoName, record.idempotencyKey, record.user, notifyCommitted);
  }
  return { stop: !isActiveFor(started, record.user) };
}

async function sendUpdateMutation(
  record: MutationOutboxRecord,
  started: number,
  headers: Record<string, string>,
  clientWriteTime: ReturnType<typeof timestampFromDate>,
  notifyCommitted: () => void,
): Promise<SendOutcome> {
  const stillActive = await uploadMutationFiles(record, () => isActiveFor(started, record.user));
  if (!stillActive) return { stop: true };

  // Re-read the durable record after attachment uploads so a discard or newer
  // edit/delete queued during the upload aborts this superseded update.
  const latest = await withStore<MutationOutboxRecord | undefined>(MUTATION_OUTBOX_STORE, "readonly", (store) =>
    store.get(record.memoName),
  );
  if (!isActiveFor(started, record.user)) return { stop: true };
  if (!latest || latest.state !== "queued" || latest.idempotencyKey !== record.idempotencyKey) {
    await reloadMutationOutbox();
    return { stop: !isActiveFor(started, record.user) };
  }

  const patch = latest.patchBytes ? fromBinary(MemoSchema, latest.patchBytes) : create(MemoSchema, { name: record.memoName });
  patch.name = record.memoName;
  if (patch.attachments.length > 0) {
    patch.attachments = patch.attachments.map(({ name }) => create(AttachmentSchema, { name }));
  }

  let updated: Memo;
  try {
    updated = await memoServiceClient.updateMemo(
      {
        memo: patch,
        updateMask: create(FieldMaskSchema, { paths: latest.updateMask ?? [] }),
        clientWriteTime,
      },
      { headers },
    );
  } catch (updateError) {
    if (!isActiveFor(started, record.user)) return { stop: true };
    // Only treat NotFound as an obsolete edit when the target memo itself is confirmed
    // deleted on the server. UpdateMemo also returns NotFound when a referenced attachment
    // or relation was deleted while the memo still exists; that must reject cleanly rather
    // than silently destroying the user's offline edit.
    if (hasConnectCode(updateError, Code.NotFound)) {
      let memoGone = false;
      try {
        await memoServiceClient.getMemo({ name: record.memoName });
      } catch (probeError) {
        if (!isActiveFor(started, record.user)) return { stop: true };
        if (hasConnectCode(probeError, Code.NotFound)) {
          memoGone = true;
        } else {
          throw probeError;
        }
      }
      if (!isActiveFor(started, record.user)) return { stop: true };
      if (memoGone) {
        try {
          await drainHandlers.onDeleted(record.memoName);
        } finally {
          await removeMutationRecord(record.memoName, record.idempotencyKey, record.user, notifyCommitted);
        }
        return { stop: !isActiveFor(started, record.user) };
      }
    }
    throw updateError;
  }

  // Commit the server-confirmed memo into replica/caches BEFORE removing the outbox
  // overlay so the UI never flashes back to the pre-edit memo and tab closure cannot
  // leave MEMO_REPLICA_STORE stale after deleting the mutation record.
  try {
    if (isActiveFor(started, record.user)) {
      await drainHandlers.onUpdated(updated);
    }
  } finally {
    await removeMutationRecord(record.memoName, record.idempotencyKey, record.user, notifyCommitted);
  }
  return { stop: !isActiveFor(started, record.user) };
}

async function handleMutationFailure(record: MutationOutboxRecord, started: number, error: unknown): Promise<SendOutcome> {
  if (!isActiveFor(started, record.user)) return { stop: true };

  const verdict = classifyFailure(error);
  if (verdict.kind === "unreachable") {
    return getReachability() === "online" ? { stop: true, retryInMs: RETRY_BASE_DELAY_MS } : { stop: true };
  }
  if (verdict.kind === "unauthenticated") return { stop: true };
  if (verdict.kind === "wait") {
    const delayMs = Math.max(verdict.delayMs ?? RETRY_BASE_DELAY_MS, RETRY_BASE_DELAY_MS);
    rememberMutationRetryAfter(delayMs, record.user);
    const nextRetryAt = Date.now() + delayMs;
    const updated = await patchInStore<MutationOutboxRecord>(MUTATION_OUTBOX_STORE, record.memoName, (stored) =>
      stored.idempotencyKey === record.idempotencyKey ? { ...stored, nextRetryAt } : undefined,
    );
    if (updated) publishMutationRecord(updated, "state");
    else await reloadMutationOutbox();
    return { stop: true, retryInMs: delayMs };
  }

  const outboxError: OutboxError = {
    code: error instanceof ConnectError ? error.code : Code.Unknown,
    message: getErrorMessage(error),
  };
  if (verdict.kind === "rejected" || record.attempts + 1 >= MAX_UNCLEAR_ATTEMPTS) {
    const updated = await patchInStore<MutationOutboxRecord>(MUTATION_OUTBOX_STORE, record.memoName, (stored) =>
      stored.idempotencyKey === record.idempotencyKey
        ? { ...stored, state: "rejected", attempts: stored.attempts + 1, lastError: outboxError, nextRetryAt: undefined }
        : undefined,
    );
    if (updated) publishMutationRecord(updated, "state");
    else await reloadMutationOutbox();
    return { stop: !isActiveFor(started, record.user) };
  }

  const nextAttempts = record.attempts + 1;
  const delayMs = Math.min(RETRY_BASE_DELAY_MS * 2 ** (nextAttempts - 1), RETRY_MAX_DELAY_MS);
  const nextRetryAt = Date.now() + delayMs;
  const updated = await patchInStore<MutationOutboxRecord>(MUTATION_OUTBOX_STORE, record.memoName, (stored) =>
    stored.idempotencyKey === record.idempotencyKey
      ? { ...stored, attempts: nextAttempts, lastError: outboxError, nextRetryAt }
      : undefined,
  );
  if (updated) publishMutationRecord(updated, "state");
  else await reloadMutationOutbox();
  return { stop: true, retryInMs: delayMs };
}

async function sendMutation(record: MutationOutboxRecord, started: number): Promise<SendOutcome> {
  if (!isActiveFor(started, record.user)) return { stop: true };
  const headers = { "Idempotency-Key": record.idempotencyKey };
  const clientWriteTime = timestampFromDate(new Date(record.clientWriteTime));
  const notifyCommitted = () => {
    if (isActiveFor(started, record.user)) drainHandlers.onCommitted?.();
  };

  try {
    return record.kind === "delete"
      ? await sendDeleteMutation(record, started, headers, clientWriteTime, notifyCommitted)
      : await sendUpdateMutation(record, started, headers, clientWriteTime, notifyCommitted);
  } catch (error) {
    return await handleMutationFailure(record, started, error);
  }
}

export function drainMutationOutbox(): Promise<void> {
  if (activeDrain) {
    rerunRequested = true;
    return activeDrain;
  }
  const user = getMutationOutboxUser();
  if (getReachability() !== "online" || !user || drainHandlers === NO_HANDLERS) return Promise.resolve();
  const started = registration;
  rerunRequested = false;
  let retryLockLater = false;
  let delayedRetryMs: number | undefined;
  activeDrain = (async () => {
    try {
      const run = async () => {
        await reloadMutationOutbox();
        for (;;) {
          if (getReachability() !== "online" || !isActiveFor(started, user)) return;
          const { next, retryDelayMs } = selectEligibleMutations(user);
          if (!next) {
            if (retryDelayMs !== undefined) delayedRetryMs = retryDelayMs;
            return;
          }
          const res = await sendMutation(next, started);
          if (res.stop) {
            if (res.retryInMs !== undefined && isActiveFor(started, user)) {
              delayedRetryMs = res.retryInMs;
            }
            return;
          }
        }
      };
      do {
        rerunRequested = false;
        retryLockLater = false;
        delayedRetryMs = undefined;
        if (typeof navigator !== "undefined" && navigator.locks) {
          await navigator.locks.request(LOCK_NAME, { ifAvailable: true }, async (lock) => {
            if (lock) {
              await run();
            } else {
              retryLockLater = true;
            }
          });
        } else {
          await run();
        }
      } while (
        !retryLockLater &&
        delayedRetryMs === undefined &&
        rerunRequested &&
        getReachability() === "online" &&
        isActiveFor(started, user)
      );
    } finally {
      activeDrain = undefined;
      if (retryLockLater && isActiveFor(started, user)) {
        requestMutationOutboxDrain(LOCK_RETRY_MS);
      } else if (rerunRequested) {
        rerunRequested = false;
        if (isActiveFor(started, user)) {
          const { next } = selectEligibleMutations(user);
          if (next) {
            requestMutationOutboxDrain(0);
          } else if (delayedRetryMs !== undefined) {
            requestMutationOutboxDrain(delayedRetryMs);
          }
        } else if (drainHandlers !== NO_HANDLERS && getMutationOutboxUser() && getReachability() === "online") {
          // A new session/registration requested a drain while the previous one was settling.
          requestMutationOutboxDrain(0);
        }
      } else if (delayedRetryMs !== undefined && isActiveFor(started, user)) {
        requestMutationOutboxDrain(delayedRetryMs);
      }
    }
  })();
  return activeDrain;
}

export function requestMutationOutboxDrain(delayMs = 0) {
  if (drainHandlers === NO_HANDLERS) return;
  let effectiveDelay = delayMs;
  const user = getMutationOutboxUser();
  if (effectiveDelay === 0 && user) {
    const { next, retryDelayMs } = selectEligibleMutations(user);
    if (!next && retryDelayMs !== undefined) {
      effectiveDelay = retryDelayMs;
    }
  }
  effectiveDelay = Math.min(Math.max(0, effectiveDelay), MAX_TIMEOUT_MS);
  if (activeDrain && effectiveDelay === 0) {
    rerunRequested = true;
    return;
  }
  clearTimeout(drainTimer);
  drainTimer = setTimeout(() => {
    drainTimer = undefined;
    void drainMutationOutbox();
  }, effectiveDelay);
}

export function startMutationOutboxDrain(handlers: MutationDrainHandlers): () => void {
  const mine = ++registration;
  drainHandlers = handlers;
  registerMutationDrainTrigger(() => requestMutationOutboxDrain());
  const stopReachable = onReachable(() => requestMutationOutboxDrain());
  // A mutation queued in another tab is drained here if that tab closes before sending it.
  const stopElsewhere = subscribeMutationOutboxElsewhere(({ hasQueued }) => {
    if (hasQueued) requestMutationOutboxDrain();
  });
  const onVisible = () => {
    if (document.visibilityState === "visible") requestMutationOutboxDrain();
  };
  document.addEventListener("visibilitychange", onVisible);
  requestMutationOutboxDrain();
  return () => {
    stopReachable();
    stopElsewhere();
    document.removeEventListener("visibilitychange", onVisible);
    clearTimeout(drainTimer);
    drainTimer = undefined;
    if (registration === mine) {
      registration++;
      drainHandlers = NO_HANDLERS;
      registerMutationDrainTrigger(undefined);
    }
  };
}

export function resetMutationOutboxDrainForTests() {
  activeDrain = undefined;
  rerunRequested = false;
  registration = 0;
  drainHandlers = NO_HANDLERS;
  inFlightFileUploads.clear();
  registerMutationDrainTrigger(undefined);
  clearTimeout(drainTimer);
  drainTimer = undefined;
}
