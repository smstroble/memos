import { create } from "@bufbuild/protobuf";
import { memoServiceClient } from "@/connect";
import { State } from "@/types/proto/api/common_pb";
import { ListMemosRequestSchema, type Memo } from "@/types/proto/api/memo_service_pb";
import { MEMO_REPLICA_STORE, SYNC_STATE_STORE, withStore, withTransaction } from "./db";
import { applyPendingMutationToMemo, subscribeMutationOutbox } from "./mutation-outbox";
import { getOutboxItems, subscribeOutbox } from "./outbox";
import { getReachability } from "./reachability";
import { isReadingCopyEnabled } from "./reading-copy";

/**
 * Normalized local replica of the signed-in user's personal memo library
 * (active + archived memos and comments), synchronized via `ListMemoChanges`
 * incremental delta pulls. Powers instant offline search, tags, calendar,
 * archived memos, and saved views.
 */

const REPLICA_SCHEMA = 1;
const BOOTSTRAP_PAGE_SIZE = 200;
const DELTA_PAGE_SIZE = 200;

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

let activeUser: string | undefined;
let loaded = false;
let syncState: ReplicaSyncState | undefined;
const baseMemos = new Map<string, Memo>();
let projectedList: Memo[] = [];
let projectedMap = new Map<string, Memo>();
const listeners = new Set<() => void>();
let syncing: Promise<void> | undefined;

function rebuildProjection() {
  const nextMap = new Map<string, Memo>();

  // 1. Start from replicated server memos for activeUser, applying pending local edits/deletes.
  for (const memo of baseMemos.values()) {
    const projected = applyPendingMutationToMemo(memo);
    if (projected) {
      nextMap.set(projected.name, projected);
    }
  }

  // 2. Overlay pending new memos/comments from the create outbox.
  for (const item of getOutboxItems()) {
    if (!nextMap.has(item.memo.name)) {
      nextMap.set(item.memo.name, item.memo);
    }
  }

  projectedMap = nextMap;
  projectedList = Array.from(nextMap.values());
  for (const listener of listeners) listener();
}

// Recompute projection whenever either outbox changes.
let outboxSubscriptionsAttached = false;
function ensureOutboxSubscriptions() {
  if (outboxSubscriptionsAttached) return;
  outboxSubscriptionsAttached = true;
  subscribeOutbox(rebuildProjection);
  subscribeMutationOutbox(rebuildProjection);
}

export function subscribeReplica(listener: () => void): () => void {
  ensureOutboxSubscriptions();
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

/** Returns all local memos for the active user with pending creates/edits/deletes overlaid. */
export const getReplicaMemos = (): Memo[] => projectedList;

/** Returns one memo by resource name from the projected replica, or undefined if absent. */
export const getReplicaMemo = (name: string): Memo | undefined => projectedMap.get(name);

/** Returns whether the replica has finished loading from IndexedDB and has data or completed bootstrap for `user`. */
export const isReplicaReady = (user: string | undefined): boolean =>
  Boolean(user && activeUser === user && loaded && (syncState?.bootstrapComplete || baseMemos.size > 0));

export const getReplicaLastSyncedAt = (): number => syncState?.lastSyncedAt ?? 0;

/** Loads the active user's replica records and sync cursor from IndexedDB into memory. */
export async function loadReplica(user: string | undefined): Promise<void> {
  ensureOutboxSubscriptions();
  if (!user || !isReadingCopyEnabled()) {
    activeUser = user;
    loaded = false;
    syncState = undefined;
    baseMemos.clear();
    rebuildProjection();
    return;
  }
  activeUser = user;
  try {
    const [storedState, storedMemos] = await Promise.all([
      withStore<ReplicaSyncState | undefined>(SYNC_STATE_STORE, "readonly", (store) => store.get(user)),
      withStore<StoredReplicaMemo[]>(MEMO_REPLICA_STORE, "readonly", (store) => store.index("user").getAll(user)),
    ]);
    if (activeUser !== user) return;
    syncState = storedState && storedState.schema === REPLICA_SCHEMA ? storedState : undefined;
    baseMemos.clear();
    for (const row of storedMemos ?? []) {
      if (row.schema === REPLICA_SCHEMA && row.memo) {
        baseMemos.set(row.name, row.memo);
      }
    }
    loaded = true;
    rebuildProjection();
  } catch {
    loaded = false;
  }
}

/** Persists one or more server-confirmed memos into the local replica. */
export async function upsertReplicaMemos(user: string, memos: Memo[]): Promise<void> {
  if (!user || memos.length === 0 || !isReadingCopyEnabled() || typeof indexedDB === "undefined") return;
  const now = Date.now();
  try {
    await withTransaction(MEMO_REPLICA_STORE, "readwrite", (tx) => {
      const store = tx.objectStore(MEMO_REPLICA_STORE);
      for (const memo of memos) {
        const row: StoredReplicaMemo = { name: memo.name, user, memo, updatedAt: now, schema: REPLICA_SCHEMA };
        store.put(row);
      }
    });
  } catch {
    return;
  }
  if (activeUser === user) {
    for (const memo of memos) baseMemos.set(memo.name, memo);
    rebuildProjection();
  }
}

/** Removes deleted memos from the local replica. */
export async function deleteReplicaMemos(names: string[]): Promise<void> {
  if (names.length === 0) return;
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
  if (changed) rebuildProjection();
}

async function saveSyncState(next: ReplicaSyncState): Promise<void> {
  await withStore(SYNC_STATE_STORE, "readwrite", (store) => store.put(next));
  if (activeUser === next.user) syncState = next;
}

async function fetchAllUserMemosByState(user: string, state: State): Promise<Memo[]> {
  const all: Memo[] = [];
  let pageToken = "";
  const filter = `creator == ${JSON.stringify(user)}`;
  for (;;) {
    const resp = await memoServiceClient.listMemos(
      create(ListMemosRequestSchema, {
        state,
        filter,
        pageSize: BOOTSTRAP_PAGE_SIZE,
        pageToken,
      }),
    );
    all.push(...resp.memos);
    if (!resp.nextPageToken) break;
    pageToken = resp.nextPageToken;
  }
  return all;
}

async function runBootstrap(user: string): Promise<void> {
  // Capture the change cursor BEFORE listing so any edits made while paging are caught by delta sync.
  const probe = await memoServiceClient.listMemoChanges({ sinceSeq: 0n });
  const [normalMemos, archivedMemos] = await Promise.all([
    fetchAllUserMemosByState(user, State.NORMAL),
    fetchAllUserMemosByState(user, State.ARCHIVED),
  ]);
  if (activeUser !== user || !isReadingCopyEnabled()) return;

  const all = [...normalMemos, ...archivedMemos];
  const now = Date.now();
  await withTransaction([MEMO_REPLICA_STORE, SYNC_STATE_STORE], "readwrite", (tx) => {
    const memoStore = tx.objectStore(MEMO_REPLICA_STORE);
    const keepNames = new Set(all.map((m) => m.name));
    // Replace all existing entries for this user cleanly.
    const cursorReq = memoStore.index("user").openCursor(user);
    cursorReq.onsuccess = () => {
      const cursor = cursorReq.result;
      if (!cursor) return;
      const row = cursor.value as StoredReplicaMemo;
      if (!keepNames.has(row.name)) cursor.delete();
      cursor.continue();
    };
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
  });

  if (activeUser !== user) return;
  baseMemos.clear();
  for (const memo of all) baseMemos.set(memo.name, memo);
  syncState = { user, lastSeq: Number(probe.nextSeq), bootstrapComplete: true, lastSyncedAt: now, schema: REPLICA_SCHEMA };
  loaded = true;
  rebuildProjection();
}

async function runDelta(user: string): Promise<void> {
  if (!syncState || !syncState.bootstrapComplete) {
    await runBootstrap(user);
  }
  if (!syncState || activeUser !== user || !isReadingCopyEnabled()) return;

  let cursor = syncState.lastSeq;
  for (;;) {
    // If cursor is 0 (no changes had occurred yet at bootstrap), probe latest or query from 0.
    const resp = await memoServiceClient.listMemoChanges({
      sinceSeq: BigInt(cursor),
      pageSize: DELTA_PAGE_SIZE,
    });
    if (activeUser !== user || !isReadingCopyEnabled()) return;
    if (resp.resetRequired) {
      await runBootstrap(user);
      return;
    }
    const nextSeq = Number(resp.nextSeq);
    if (cursor === 0 && nextSeq > 0) {
      // Cursor 0 is a probe on the server; re-bootstrap once to pick up changes that landed at seq 1..nextSeq.
      await runBootstrap(user);
      return;
    }
    if (resp.memos.length > 0) {
      await upsertReplicaMemos(user, resp.memos);
    }
    if (resp.deletedMemoNames.length > 0) {
      await deleteReplicaMemos(resp.deletedMemoNames);
    }
    cursor = nextSeq;
    await saveSyncState({
      user,
      lastSeq: cursor,
      bootstrapComplete: true,
      lastSyncedAt: Date.now(),
      schema: REPLICA_SCHEMA,
    });
    if (!resp.hasMore) break;
  }
}

/** Runs incremental sync (or initial bootstrap) for the signed-in user when online. */
export function syncReplica(user: string | undefined): Promise<void> {
  if (!user || !isReadingCopyEnabled() || getReachability() !== "online") return Promise.resolve();
  syncing ??= (async () => {
    try {
      if (!loaded || activeUser !== user) {
        await loadReplica(user);
      }
      await runDelta(user);
    } catch {
      // Sync is best-effort; transport failures flip reachability via connect.ts.
    } finally {
      syncing = undefined;
    }
  })();
  return syncing;
}

/** Clears all replica memos and sync cursors (called on sign-out or when keeping memos on device is turned off). */
export async function clearReplica(): Promise<void> {
  baseMemos.clear();
  syncState = undefined;
  loaded = false;
  rebuildProjection();
  if (typeof indexedDB === "undefined") return;
  await Promise.allSettled([
    withStore(MEMO_REPLICA_STORE, "readwrite", (store) => store.clear()),
    withStore(SYNC_STATE_STORE, "readwrite", (store) => store.clear()),
  ]);
}

export function resetReplicaForTests() {
  activeUser = undefined;
  loaded = false;
  syncState = undefined;
  baseMemos.clear();
  projectedList = [];
  projectedMap = new Map();
  listeners.clear();
  outboxSubscriptionsAttached = false;
  syncing = undefined;
}
