import { create } from "@bufbuild/protobuf";
import { memoServiceClient } from "@/connect";
import { State } from "@/types/proto/api/common_pb";
import { ListMemosRequestSchema, type Memo } from "@/types/proto/api/memo_service_pb";
import { MEMO_REPLICA_STORE, SYNC_STATE_STORE, withStore, withTransaction } from "./db";
import { applyPendingMutationToMemo, subscribeMutationOutbox } from "./mutation-outbox";
import { getOutboxItems, subscribeOutbox } from "./outbox";
import { getReachability } from "./reachability";
import {
  getReadingCopyClearings,
  isReadingCopyEnabled,
  isReadingCopyWritable,
  purgeMemosFromViews,
  subscribeReadingCopyCleared,
  waitForReadingCopyReady,
} from "./reading-copy";

/**
 * Normalized local replica of the signed-in user's personal memo library
 * (active + archived memos and comments), synchronized via `ListMemoChanges`
 * incremental delta pulls. Powers instant offline search, tags, calendar,
 * archived memos, and saved views.
 */

const REPLICA_SCHEMA = 1;
const BOOTSTRAP_PAGE_SIZE = 200;
const DELTA_PAGE_SIZE = 200;
const SYNC_RPC_TIMEOUT_MS = 30_000;
const REPLICA_LOCK_NAME = "memos-replica-sync";
const REPLICA_CHANNEL_NAME = "memos-replica";

interface StoredReplicaMemo {
  name: string;
  user: string;
  memo: Memo;
  updatedAt: number;
  schema: number;
}

export interface ReplicaSyncState {
  user: string;
  lastSeq: number;
  bootstrapComplete: boolean;
  lastSyncedAt: number;
  schema: number;
}

export interface ReplicaSnapshot {
  memos: Memo[];
  memosByName: ReadonlyMap<string, Memo>;
  user: string | undefined;
  ready: boolean;
  lastSyncedAt: number;
}

type ReplicaBroadcastMessage = { kind: "updated"; user: string };

let activeUser: string | undefined;
let loaded = false;
let syncState: ReplicaSyncState | undefined;
const baseMemos = new Map<string, Memo>();
let projectedList: Memo[] = [];
let projectedMap = new Map<string, Memo>();
let replicaSnapshot: ReplicaSnapshot = {
  memos: projectedList,
  memosByName: projectedMap,
  user: undefined,
  ready: false,
  lastSyncedAt: 0,
};
const listeners = new Set<() => void>();
let syncing: Promise<boolean> | undefined;
let pendingSyncUser: string | undefined;
let activeSyncController: AbortController | undefined;
let replicaChannel: BroadcastChannel | null | undefined;
// Monotonic version incremented on every local replica mutation so an overlapping
// IndexedDB reload from BroadcastChannel never overwrites newer in-memory state.
let localVersion = 0;
let reloadSeq = 0;
// Monotonic counter incremented synchronously on every loadReplica/clearReplica/clear
// so an older loadReplica call never overwrites a newer one.
let loadGeneration = 0;
// Monotonic counter incremented only on account switches, clearReplica, or reading-copy clear
// so same-user loadReplica calls do not cancel an active syncReplica.
let syncGeneration = 0;

const isStillReadable = (since: number) => isReadingCopyEnabled() && getReadingCopyClearings() === since;
const isStillWritable = (since: number, user: string) => isReadingCopyWritable(user) && getReadingCopyClearings() === since;

function abortActiveSync() {
  syncGeneration++;
  activeSyncController?.abort();
  activeSyncController = undefined;
}

/** Runs one network RPC under both the active sync's cancellation signal and a bounded timeout. */
async function withSyncTimeout<T>(parentSignal: AbortSignal, fn: (signal: AbortSignal) => Promise<T>): Promise<T> {
  if (parentSignal.aborted) {
    throw new DOMException("Replica sync aborted", "AbortError");
  }
  const controller = new AbortController();
  const onParentAbort = () => controller.abort();
  parentSignal.addEventListener("abort", onParentAbort, { once: true });
  const timer = setTimeout(() => controller.abort(), SYNC_RPC_TIMEOUT_MS);
  try {
    return await fn(controller.signal);
  } finally {
    clearTimeout(timer);
    parentSignal.removeEventListener("abort", onParentAbort);
  }
}

function computeReplicaReady(user: string | undefined): boolean {
  return Boolean(user && isReadingCopyEnabled() && activeUser === user && loaded && syncState?.bootstrapComplete);
}

function updateSnapshotAndNotify() {
  replicaSnapshot = {
    memos: projectedList,
    memosByName: projectedMap,
    user: activeUser,
    ready: computeReplicaReady(activeUser),
    lastSyncedAt: syncState?.lastSyncedAt ?? 0,
  };
  for (const listener of listeners) listener();
}

function resetInMemoryReplica() {
  localVersion++;
  baseMemos.clear();
  syncState = undefined;
  loaded = false;
  rebuildProjection();
}

function rebuildProjection() {
  const nextMap = new Map<string, Memo>();

  // 1. Start from replicated server memos for activeUser, applying pending local edits/deletes.
  for (const memo of baseMemos.values()) {
    const projected = applyPendingMutationToMemo(memo);
    if (projected) {
      nextMap.set(projected.name, projected);
    }
  }

  // 2. Overlay pending new memos/comments from the create outbox unconditionally so an
  // in-flight edited create-outbox record is never shadowed by an older server copy.
  for (const item of getOutboxItems()) {
    nextMap.set(item.memo.name, item.memo);
  }

  projectedMap = nextMap;
  projectedList = Array.from(nextMap.values());
  updateSnapshotAndNotify();
}

function getReplicaChannel(): BroadcastChannel | null {
  if (replicaChannel !== undefined) return replicaChannel;
  try {
    replicaChannel = new BroadcastChannel(REPLICA_CHANNEL_NAME);
    replicaChannel.onmessage = (event: MessageEvent<ReplicaBroadcastMessage>) => {
      const msg = event.data;
      if (msg?.kind === "updated" && msg.user && msg.user === activeUser && isReadingCopyEnabled()) {
        const expectedUser = msg.user;
        const since = getReadingCopyClearings();
        const expectedLoadGen = loadGeneration;
        void withLocalCommitLock(async () => {
          if (activeUser !== expectedUser || !isStillReadable(since) || loadGeneration !== expectedLoadGen) return;
          await reloadReplicaFromIDB(expectedUser, since, expectedLoadGen);
        });
      }
    };
  } catch {
    replicaChannel = null;
  }
  return replicaChannel;
}

function broadcastReplicaUpdated(user: string | undefined) {
  if (!user) return;
  try {
    getReplicaChannel()?.postMessage({ kind: "updated", user } satisfies ReplicaBroadcastMessage);
  } catch {
    // BroadcastChannel unavailable.
  }
}

// Serializes fast, local IndexedDB reads/commits within this tab without ever holding a lock
// across network RPCs, so cold-boot hydration and outbox settlement never stall behind syncReplica.
let localCommitQueue: Promise<unknown> = Promise.resolve();

async function withLocalCommitLock<T>(fn: () => Promise<T>): Promise<T> {
  const next = localCommitQueue.then(fn, fn);
  localCommitQueue = next.then(
    () => undefined,
    () => undefined,
  );
  return next;
}

// Cross-tab Web Lock used exclusively by syncReplica's network delta/bootstrap loop so two tabs
// do not duplicate server pulls. Lock hierarchy: withSyncNetworkLock -> withLocalCommitLock.
async function withSyncNetworkLock<T>(signal: AbortSignal, fn: () => Promise<T>): Promise<T> {
  if (typeof navigator !== "undefined" && navigator.locks) {
    return navigator.locks.request(REPLICA_LOCK_NAME, { signal }, fn);
  }
  return fn();
}

// Recompute projection whenever either outbox changes, and purge in-memory state on reading-copy clear.
let subscriptionsAttached = false;
function ensureSubscriptions() {
  if (subscriptionsAttached) return;
  subscriptionsAttached = true;
  subscribeOutbox(rebuildProjection);
  subscribeMutationOutbox(rebuildProjection);
  subscribeReadingCopyCleared(() => {
    loadGeneration++;
    abortActiveSync();
    resetInMemoryReplica();
  });
  getReplicaChannel();
}

export function subscribeReplica(listener: () => void): () => void {
  ensureSubscriptions();
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

/** Returns an immutable snapshot of the projected replica, readiness, active user, and sync timestamp. */
export const getReplicaSnapshot = (): ReplicaSnapshot => replicaSnapshot;

/** Returns all local memos for the active user with pending creates/edits/deletes overlaid. */
export const getReplicaMemos = (): Memo[] => projectedList;

/** Returns one memo by resource name from the projected replica, or undefined if absent. */
export const getReplicaMemo = (name: string): Memo | undefined => projectedMap.get(name);

/** Returns the server-confirmed base replica memo without pending local mutation overlays. */
export const getBaseReplicaMemo = (name: string): Memo | undefined => baseMemos.get(name);

/** Returns whether the replica has finished loading from IndexedDB and completed full bootstrap for `user`. */
export const isReplicaReady = (user: string | undefined): boolean => computeReplicaReady(user);

async function reloadReplicaFromIDB(user: string, since: number, expectedLoadGen = loadGeneration): Promise<void> {
  const myReload = ++reloadSeq;
  const startVersion = localVersion;
  if (!(await waitForReadingCopyReady()) || activeUser !== user || !isStillReadable(since)) return;
  if (reloadSeq !== myReload || localVersion !== startVersion || loadGeneration !== expectedLoadGen) return;
  try {
    let storedState: ReplicaSyncState | undefined;
    let storedMemos: StoredReplicaMemo[] | undefined;
    await withTransaction([SYNC_STATE_STORE, MEMO_REPLICA_STORE], "readonly", (tx) => {
      const stateReq = tx.objectStore(SYNC_STATE_STORE).get(user);
      stateReq.onsuccess = () => {
        storedState = stateReq.result as ReplicaSyncState | undefined;
      };
      const memosReq = tx.objectStore(MEMO_REPLICA_STORE).index("user").getAll(user);
      memosReq.onsuccess = () => {
        storedMemos = memosReq.result as StoredReplicaMemo[];
      };
    });
    if (
      activeUser !== user ||
      !isStillReadable(since) ||
      reloadSeq !== myReload ||
      localVersion !== startVersion ||
      loadGeneration !== expectedLoadGen
    ) {
      return;
    }
    syncState = storedState && storedState.schema === REPLICA_SCHEMA ? storedState : undefined;
    baseMemos.clear();
    for (const row of storedMemos ?? []) {
      if (row.schema === REPLICA_SCHEMA && row.memo && row.memo.creator === user) {
        baseMemos.set(row.name, row.memo);
      }
    }
    loaded = true;
    rebuildProjection();
  } catch {
    if (reloadSeq !== myReload || localVersion !== startVersion || loadGeneration !== expectedLoadGen) return;
    loaded = false;
    updateSnapshotAndNotify();
  }
}

async function loadReplicaUnlocked(user: string, since: number, expectedLoadGen: number): Promise<void> {
  if (!isStillReadable(since) || loadGeneration !== expectedLoadGen) return;
  if (activeUser !== user) {
    resetInMemoryReplica();
  }
  activeUser = user;
  await reloadReplicaFromIDB(user, since, expectedLoadGen);
}

/** Loads the active user's replica records and sync cursor from IndexedDB into memory. */
export async function loadReplica(user: string | undefined): Promise<void> {
  ensureSubscriptions();
  const userChanged = activeUser !== user;
  const myLoadGen = ++loadGeneration;
  if (userChanged) {
    abortActiveSync();
  }
  if (!user || !isReadingCopyEnabled()) {
    activeUser = user;
    resetInMemoryReplica();
    return;
  }
  const since = getReadingCopyClearings();
  await withLocalCommitLock(() => loadReplicaUnlocked(user, since, myLoadGen));
}

/** Persists one or more server-confirmed memos into the local replica for the verified active user. */
export async function upsertReplicaMemos(user: string, memos: Memo[]): Promise<void> {
  ensureSubscriptions();
  const owned = memos.filter((memo) => memo.creator === user);
  if (!user || owned.length === 0 || activeUser !== user || !isReadingCopyWritable(user) || typeof indexedDB === "undefined") return;
  const since = getReadingCopyClearings();
  await withLocalCommitLock(async () => {
    if (!(await waitForReadingCopyReady()) || activeUser !== user || !isStillWritable(since, user)) return;
    const now = Date.now();
    let committed = false;
    try {
      await withTransaction(MEMO_REPLICA_STORE, "readwrite", (tx) => {
        if (activeUser !== user || !isStillWritable(since, user)) return;
        const store = tx.objectStore(MEMO_REPLICA_STORE);
        for (const memo of owned) {
          const row: StoredReplicaMemo = { name: memo.name, user, memo, updatedAt: now, schema: REPLICA_SCHEMA };
          store.put(row);
        }
        committed = true;
      });
    } catch {
      return;
    }
    if (committed && activeUser === user && isStillWritable(since, user)) {
      localVersion++;
      for (const memo of owned) baseMemos.set(memo.name, memo);
      rebuildProjection();
      broadcastReplicaUpdated(user);
    }
  });
}

/** Removes deleted memos from the local replica. */
export async function deleteReplicaMemos(names: string[]): Promise<void> {
  if (names.length === 0) return;
  const user = activeUser;
  const since = getReadingCopyClearings();
  await withLocalCommitLock(async () => {
    if (user !== undefined && activeUser !== user) return;
    if (getReadingCopyClearings() !== since) return;
    if (typeof indexedDB !== "undefined") {
      try {
        await withTransaction(MEMO_REPLICA_STORE, "readwrite", (tx) => {
          const store = tx.objectStore(MEMO_REPLICA_STORE);
          for (const name of names) store.delete(name);
        });
      } catch {
        // Best-effort cleanup when IndexedDB is unavailable.
      }
    }
    let changed = false;
    for (const name of names) {
      if (baseMemos.delete(name)) changed = true;
    }
    if (changed) {
      localVersion++;
      rebuildProjection();
      broadcastReplicaUpdated(user);
    }
  });
}

async function fetchAllUserMemosByState(user: string, state: State, parentSignal: AbortSignal): Promise<Memo[]> {
  const all: Memo[] = [];
  let pageToken = "";
  const filter = `creator == ${JSON.stringify(user)}`;
  for (;;) {
    const resp = await withSyncTimeout(parentSignal, (signal) =>
      memoServiceClient.listMemos(
        create(ListMemosRequestSchema, {
          state,
          filter,
          pageSize: BOOTSTRAP_PAGE_SIZE,
          pageToken,
        }),
        { signal },
      ),
    );
    all.push(...resp.memos);
    if (!resp.nextPageToken) break;
    pageToken = resp.nextPageToken;
  }
  return all;
}

async function runBootstrap(user: string, since: number, startSyncGen: number, signal: AbortSignal): Promise<boolean> {
  if (!(await waitForReadingCopyReady()) || activeUser !== user || !isStillWritable(since, user) || syncGeneration !== startSyncGen) {
    return false;
  }
  // Capture the change cursor BEFORE listing so any edits made while paging are caught by delta sync.
  const probe = await withSyncTimeout(signal, (rpcSignal) => memoServiceClient.listMemoChanges({ sinceSeq: 0n }, { signal: rpcSignal }));
  const [normalMemos, archivedMemos] = await Promise.all([
    fetchAllUserMemosByState(user, State.NORMAL, signal),
    fetchAllUserMemosByState(user, State.ARCHIVED, signal),
  ]);
  if (
    signal.aborted ||
    !(await waitForReadingCopyReady()) ||
    activeUser !== user ||
    !isStillWritable(since, user) ||
    syncGeneration !== startSyncGen
  ) {
    return false;
  }

  // Enforce ownership before writing to the personal replica.
  const all = [...normalMemos, ...archivedMemos].filter((memo) => memo.creator === user);
  return await withLocalCommitLock(async () => {
    if (signal.aborted || activeUser !== user || !isStillWritable(since, user) || syncGeneration !== startSyncGen) return false;
    const now = Date.now();
    let committed = false;
    await withTransaction([MEMO_REPLICA_STORE, SYNC_STATE_STORE], "readwrite", (tx) => {
      if (activeUser !== user || !isStillWritable(since, user) || syncGeneration !== startSyncGen) return;
      const memoStore = tx.objectStore(MEMO_REPLICA_STORE);
      // Replace all existing entries cleanly in O(1), pruning both stale entries for this
      // user and any orphaned rows left by another account without overlapping cursor/put order.
      memoStore.clear();
      for (const memo of all) {
        memoStore.put({ name: memo.name, user, memo, updatedAt: now, schema: REPLICA_SCHEMA } satisfies StoredReplicaMemo);
      }
      tx.objectStore(SYNC_STATE_STORE).put({
        user,
        lastSeq: Number(probe.nextSeq),
        bootstrapComplete: true,
        lastSyncedAt: now,
        schema: REPLICA_SCHEMA,
      } satisfies ReplicaSyncState);
      committed = true;
    });

    if (!committed || activeUser !== user || !isStillWritable(since, user) || syncGeneration !== startSyncGen) return false;
    localVersion++;
    baseMemos.clear();
    for (const memo of all) baseMemos.set(memo.name, memo);
    syncState = { user, lastSeq: Number(probe.nextSeq), bootstrapComplete: true, lastSyncedAt: now, schema: REPLICA_SCHEMA };
    loaded = true;
    rebuildProjection();
    broadcastReplicaUpdated(user);
    return true;
  });
}

async function runDelta(user: string, since: number, startSyncGen: number, signal: AbortSignal): Promise<boolean> {
  if (
    signal.aborted ||
    !(await waitForReadingCopyReady()) ||
    activeUser !== user ||
    !isStillWritable(since, user) ||
    syncGeneration !== startSyncGen
  ) {
    return false;
  }
  if (!syncState || !syncState.bootstrapComplete) {
    if (!(await runBootstrap(user, since, startSyncGen, signal))) return false;
  }
  if (signal.aborted || !syncState || activeUser !== user || !isStillWritable(since, user) || syncGeneration !== startSyncGen) return false;

  let cursor = syncState.lastSeq;
  let didRebootstrap = false;
  for (;;) {
    // If cursor is 0 (no changes had occurred yet at bootstrap), probe latest or query from 0.
    const resp = await withSyncTimeout(signal, (rpcSignal) =>
      memoServiceClient.listMemoChanges(
        {
          sinceSeq: BigInt(cursor),
          pageSize: DELTA_PAGE_SIZE,
        },
        { signal: rpcSignal },
      ),
    );
    if (signal.aborted || activeUser !== user || !isStillWritable(since, user) || syncGeneration !== startSyncGen) return false;
    const rawNextSeq = Number(resp.nextSeq);
    if (resp.resetRequired || (cursor === 0 && rawNextSeq > 0)) {
      if (didRebootstrap) return false;
      didRebootstrap = true;
      if (!(await runBootstrap(user, since, startSyncGen, signal))) return false;
      if (signal.aborted || !syncState || activeUser !== user || !isStillWritable(since, user) || syncGeneration !== startSyncGen) {
        return false;
      }
      cursor = syncState.lastSeq;
      continue;
    }

    const nextSeq = Math.max(cursor, rawNextSeq);
    // Enforce ownership before writing to the personal replica.
    const ownedMemos = resp.memos.filter((memo) => memo.creator === user);
    if (!(await waitForReadingCopyReady())) return false;

    // Apply memo upserts, tombstones, and the sync cursor in a single atomic IndexedDB
    // transaction under localCommitQueue so outbox commits never interleave partial state.
    const nextCursor = await withLocalCommitLock(async (): Promise<number | undefined> => {
      if (signal.aborted || activeUser !== user || !isStillWritable(since, user) || syncGeneration !== startSyncGen) return undefined;
      const now = Date.now();
      const nextState: ReplicaSyncState = {
        user,
        lastSeq: nextSeq,
        bootstrapComplete: true,
        lastSyncedAt: now,
        schema: REPLICA_SCHEMA,
      };
      let committed = false;
      let committedState = nextState;
      try {
        await withTransaction([MEMO_REPLICA_STORE, SYNC_STATE_STORE], "readwrite", (tx) => {
          if (activeUser !== user || !isStillWritable(since, user) || syncGeneration !== startSyncGen) return;
          const stateStore = tx.objectStore(SYNC_STATE_STORE);
          const existingReq = stateStore.get(user);
          existingReq.onsuccess = () => {
            if (activeUser !== user || !isStillWritable(since, user) || syncGeneration !== startSyncGen) {
              tx.abort();
              return;
            }
            const memoStore = tx.objectStore(MEMO_REPLICA_STORE);
            for (const memo of ownedMemos) {
              memoStore.put({ name: memo.name, user, memo, updatedAt: now, schema: REPLICA_SCHEMA } satisfies StoredReplicaMemo);
            }
            for (const name of resp.deletedMemoNames) {
              memoStore.delete(name);
            }
            const existing = existingReq.result as ReplicaSyncState | undefined;
            const persistedSeq = existing && existing.schema === REPLICA_SCHEMA ? existing.lastSeq : 0;
            committedState = persistedSeq > nextState.lastSeq ? { ...nextState, lastSeq: persistedSeq } : nextState;
            stateStore.put(committedState);
            committed = true;
          };
        });
      } catch {
        return undefined;
      }

      if (!committed || activeUser !== user || !isStillWritable(since, user) || syncGeneration !== startSyncGen) return undefined;
      localVersion++;
      for (const memo of ownedMemos) baseMemos.set(memo.name, memo);
      for (const name of resp.deletedMemoNames) baseMemos.delete(name);
      if (resp.deletedMemoNames.length > 0) {
        void purgeMemosFromViews(user, resp.deletedMemoNames);
      }
      syncState = committedState;
      const changed = ownedMemos.length > 0 || resp.deletedMemoNames.length > 0 || committedState.lastSeq > cursor;
      if (ownedMemos.length > 0 || resp.deletedMemoNames.length > 0) {
        rebuildProjection();
      } else {
        updateSnapshotAndNotify();
      }
      if (changed) broadcastReplicaUpdated(user);
      return committedState.lastSeq;
    });

    if (nextCursor === undefined) return false;
    cursor = nextCursor;
    if (!resp.hasMore) break;
  }
  return true;
}

/**
 * Runs incremental sync (or initial bootstrap) for the signed-in user when online,
 * serialized across tabs via Web Locks and re-reading the IndexedDB cursor inside the lock
 * so sibling tabs never race bootstrap or regress `lastSeq`. Network calls are bounded and
 * aborted immediately on account switch or reading-copy clear without blocking local IDB reads/writes.
 * Returns `true` when sync completed cleanly against the server.
 */
export function syncReplica(user: string | undefined): Promise<boolean> {
  ensureSubscriptions();
  if (!user || !isReadingCopyWritable(user) || getReachability() !== "online") return Promise.resolve(false);
  if (syncing) {
    pendingSyncUser = user;
    return syncing;
  }
  const runOnce = async (targetUser: string): Promise<boolean> => {
    const since = getReadingCopyClearings();
    const startSyncGen = syncGeneration;
    const controller = new AbortController();
    activeSyncController = controller;
    try {
      return await withSyncNetworkLock(controller.signal, async () => {
        if (
          controller.signal.aborted ||
          !(await waitForReadingCopyReady()) ||
          !isStillWritable(since, targetUser) ||
          syncGeneration !== startSyncGen
        ) {
          return false;
        }
        await withLocalCommitLock(async () => {
          if (controller.signal.aborted || !isStillWritable(since, targetUser) || syncGeneration !== startSyncGen) return;
          if (activeUser !== targetUser) {
            await loadReplicaUnlocked(targetUser, since, loadGeneration);
          } else {
            // Always re-read SYNC_STATE_STORE inside the sync lock so a background tab picks up
            // any cursor advance committed by another tab before issuing ListMemoChanges.
            const storedState = await withStore<ReplicaSyncState | undefined>(SYNC_STATE_STORE, "readonly", (store) =>
              store.get(targetUser),
            );
            if (activeUser !== targetUser || !isStillWritable(since, targetUser) || syncGeneration !== startSyncGen) return;
            const validStored = storedState && storedState.schema === REPLICA_SCHEMA ? storedState : undefined;
            if (!loaded || validStored?.lastSeq !== syncState?.lastSeq || validStored?.bootstrapComplete !== syncState?.bootstrapComplete) {
              await reloadReplicaFromIDB(targetUser, since, loadGeneration);
            }
          }
        });
        if (
          controller.signal.aborted ||
          activeUser !== targetUser ||
          !isStillWritable(since, targetUser) ||
          syncGeneration !== startSyncGen
        ) {
          return false;
        }
        return await runDelta(targetUser, since, startSyncGen, controller.signal);
      });
    } catch {
      // Sync is best-effort; transport failures flip reachability via connect.ts.
      return false;
    } finally {
      if (activeSyncController === controller) {
        activeSyncController = undefined;
      }
    }
  };
  syncing = (async () => {
    let lastResult = false;
    try {
      let target: string | undefined = user;
      while (target) {
        pendingSyncUser = undefined;
        lastResult = await runOnce(target);
        const next = pendingSyncUser;
        target = next && isReadingCopyWritable(next) && getReachability() === "online" ? next : undefined;
      }
      return lastResult;
    } finally {
      syncing = undefined;
      pendingSyncUser = undefined;
    }
  })();
  return syncing;
}

/**
 * Direct helper to clear replica memos and sync cursors (for standalone callers and tests).
 * Production sign-out and setting-toggle clearing runs through `clearReadingCopy()`.
 */
export async function clearReplica(): Promise<void> {
  loadGeneration++;
  abortActiveSync();
  activeUser = undefined;
  resetInMemoryReplica();
  if (typeof indexedDB === "undefined") return;
  await Promise.allSettled([
    withStore(MEMO_REPLICA_STORE, "readwrite", (store) => store.clear()),
    withStore(SYNC_STATE_STORE, "readwrite", (store) => store.clear()),
  ]);
}

export function resetReplicaForTests() {
  abortActiveSync();
  activeUser = undefined;
  loaded = false;
  syncState = undefined;
  baseMemos.clear();
  projectedList = [];
  projectedMap = new Map();
  replicaSnapshot = { memos: projectedList, memosByName: projectedMap, user: undefined, ready: false, lastSyncedAt: 0 };
  listeners.clear();
  subscriptionsAttached = false;
  syncing = undefined;
  pendingSyncUser = undefined;
  localVersion = 0;
  reloadSeq = 0;
  loadGeneration = 0;
  syncGeneration = 0;
  localCommitQueue = Promise.resolve();
  try {
    replicaChannel?.close();
  } catch {
    // Ignore close errors.
  }
  replicaChannel = undefined;
}
