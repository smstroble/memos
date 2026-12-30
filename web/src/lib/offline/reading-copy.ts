import type { Query, QueryClient, QueryKey } from "@tanstack/react-query";
import { getDevicePreferences } from "@/lib/device-preferences";
import { memosInQueryData, withoutMemo } from "@/lib/memo-collection";
import { memoNamePrefix } from "@/lib/resource-names";
import type { InstanceProfile, InstanceSetting } from "@/types/proto/api/instance_service_pb";
import type { UserSetting_TagsSetting } from "@/types/proto/api/user_service_pb";
import { MEMO_REPLICA_STORE, SNAPSHOT_STORE, SYNC_STATE_STORE, VIEWS_STORE, withStore, withTransaction } from "./db";
import { newResourceId } from "./ids";
import { MUTATION_RETRY_KEY_PREFIX } from "./mutation-outbox";
import { getPendingMemo, OUTBOX_RETRY_KEY_PREFIX } from "./outbox";

/**
 * The reading copy: what the app last showed, kept in the browser so it can be shown again
 * when the server does not answer. It has four parts: a snapshot of the account and the
 * instance the app last started with, the data of the views that were opened, the normalized
 * local replica of the signed-in user's personal memos, and the attachment images and files
 * that were displayed (kept by the service worker).
 *
 * It is a copy, never a source: the server is asked first whenever it answers, and the
 * whole copy can be deleted at any time and downloaded again.
 */

/** A copy older than this is not shown: it may come from a session that was revoked since. */
export const READING_COPY_MAX_AGE_MS = 30 * 24 * 60 * 60 * 1000;
/** The most views kept. Beyond it the ones refreshed longest ago are dropped. */
const READING_COPY_MAX_VIEWS = 200;
/** The cache of attachment images, filled by the service worker while it exists. */
const IMAGE_CACHE = "memos-images";
/** The cache of non-image attachments (PDFs, audio, docs), filled by the service worker while it exists. */
const ATTACHMENT_CACHE = "memos-attachments";
/** Bumped when the shape of what is stored changes. */
const SCHEMA = 2;
const WRITE_DELAY_MS = 250;

interface StoredView {
  hash: string;
  key: QueryKey;
  data: unknown;
  updatedAt: number;
  user: string;
  schema: number;
}

export type SnapshotKind = "account" | "instance";

interface StoredSnapshot {
  kind: SnapshotKind;
  /** The user it was taken for. Empty for the instance snapshot, which is kept only while a user is known. */
  user: string;
  savedAt: number;
  schema: number;
  value: unknown;
}

/**
 * Whether a query's data belongs in the reading copy. This names what is kept, so that a
 * query added later is left out until someone decides it belongs. Kept is what a signed-in
 * user reads: memos, attachments, people's public profiles and counts, the user's own
 * Spaces and their members. Left out is what only an administrator or a Space manager sees
 * (the member list of the instance, counts across every user, invitations), and what is not
 * content (settings, notifications).
 */
export function isStoredQuery(key: QueryKey): boolean {
  const [root, kind, ...rest] = key;
  switch (root) {
    case "memos":
    case "attachments":
      return true;
    case "users":
      if (kind === "stats") return rest[0] !== "all";
      return kind === "detail" || kind === "current" || kind === "memoViews" || kind === "byNames" || kind === "byUsernames";
    case "spaces":
      // ["spaces", "space", viewer, space] and its "members"; never its "invitations".
      return kind === "list" || (kind === "space" && rest[2] !== "invitations");
    default:
      return false;
  }
}

/** Whether this browser can keep a reading copy at all: a secure context with a database. */
export const canKeepReadingCopy = (): boolean =>
  typeof window !== "undefined" && window.isSecureContext === true && typeof indexedDB !== "undefined";

/** Whether the reading copy is on: possible here, and not turned off on this device. */
export const isReadingCopyEnabled = (): boolean => canKeepReadingCopy() && getDevicePreferences().keepOnDevice;

// Counts each clearing of the copy. A read or a write that began before a clearing must not
// bring back what the clearing removed, however quickly the copy is turned on again.
let clearings = 0;
/** Current clearing generation so sibling caches (e.g. local replica) abort stale writes. */
export const getReadingCopyClearings = (): number => clearings;
/** Whether the copy is on and has not been cleared since `since`. */
const isStill = (since: number) => clearings === since && isReadingCopyEnabled();

const clearListeners = new Set<() => void>();

/** Calls `listener` immediately whenever this or another tab clears the reading copy. */
export function subscribeReadingCopyCleared(listener: () => void): () => void {
  clearListeners.add(listener);
  return () => {
    clearListeners.delete(listener);
  };
}

function notifyCleared() {
  for (const listener of clearListeners) listener();
}

/**
 * Another tab cleared the copy. This tab's count moves with it, so a read or a write that
 * is under way here does not bring back what that tab removed. Exported for tests.
 */
export function noteClearingElsewhere() {
  clearings++;
  preloadedSnapshots.clear();
  heldInstance = undefined;
  lastInstance = undefined;
  for (const { timer } of pendingWrites.values()) clearTimeout(timer);
  pendingWrites.clear();
  notifyCleared();
}

// Set while a clearing has started and not yet finished in full. It outlives the page, so a
// clearing cut short by leaving the page, or one whose deletion failed, is finished by the
// next page before that page reads anything from the copy.
export const CLEARING_KEY = "memos-reading-copy-clearing";

function markClearing(pending: boolean) {
  try {
    if (pending) localStorage.setItem(CLEARING_KEY, "1");
    else localStorage.removeItem(CLEARING_KEY);
  } catch {
    // No storage for the mark: the clearing itself is still tried.
  }
}

function isClearingUnfinished(): boolean {
  try {
    return localStorage.getItem(CLEARING_KEY) !== null;
  } catch {
    return false;
  }
}

// Clearings that have started on this page and not yet ended, and whether one of them failed.
const clearingsUnderWay = new Set<Promise<unknown>>();
let clearingFailed = false;
let recovery: Promise<void> | undefined;

/**
 * Whether the copy may be read and written now: no clearing is left unfinished. A clearing
 * still under way is waited for, and one that an earlier page did not finish, or that
 * failed, is tried again first. While it cannot be finished the copy stays closed: nothing
 * is read from it and nothing is added to it, and the next call tries once more.
 */
async function copyIsUsable(): Promise<boolean> {
  if (!isClearingUnfinished()) return true;
  if (clearingsUnderWay.size > 0) await Promise.allSettled([...clearingsUnderWay]);
  if (!isClearingUnfinished()) return true;
  recovery ??= runClearing(true).finally(() => {
    recovery = undefined;
  });
  await recovery;
  return !isClearingUnfinished();
}

/**
 * Waits for any unfinished or in-flight reading-copy clearing to complete before
 * sibling stores (such as the local memo replica) touch IndexedDB.
 */
export const waitForReadingCopyReady = (): Promise<boolean> => copyIsUsable();

const CLEARING_CHANNEL = "memos-reading-copy";
let clearingChannel: BroadcastChannel | null | undefined;

/** Tells the other tabs of a clearing, and hears of theirs. */
function getClearingChannel(): BroadcastChannel | null {
  if (clearingChannel !== undefined) return clearingChannel;
  try {
    clearingChannel = new BroadcastChannel(CLEARING_CHANNEL);
    clearingChannel.onmessage = (event) => {
      if (event.data === "cleared") noteClearingElsewhere();
    };
  } catch {
    clearingChannel = null;
  }
  return clearingChannel;
}

const changeListeners = new Set<() => void>();

/** Calls `listener` whenever this page writes to the copy or clears it. Returns the way to stop. */
export function subscribeReadingCopy(listener: () => void): () => void {
  changeListeners.add(listener);
  return () => {
    changeListeners.delete(listener);
  };
}

function noteCopyChanged() {
  for (const listener of changeListeners) listener();
}

// Views written since the last trim, so a long-lived tab keeps to the cap too.
let writesSinceTrim = 0;
const TRIM_AFTER_WRITES = 25;

const isCurrent = (record: { schema: number }) => record.schema === SCHEMA;
const isFresh = (time: number) => Date.now() - time <= READING_COPY_MAX_AGE_MS;

// ---------------------------------------------------------------------------
// Snapshots
// ---------------------------------------------------------------------------

/** What is kept of the instance for a start with no server. */
export interface InstanceSnapshot {
  profile: InstanceProfile;
  settings: InstanceSetting[];
  /** JWT subject that owned this profile response, used to gate caller-scoped fields. */
  tokenSubject?: string;
}

/** Strips caller-scoped profile fields (admin metadata, AI feature flags) from an InstanceProfile. */
export function stripCallerScopedProfile(profile: InstanceProfile): InstanceProfile {
  return { ...profile, admin: undefined, aiFeatures: undefined };
}

/** Strips caller-scoped fields from an InstanceSnapshot before persisting or restoring across accounts. */
function stripCallerScopedInstanceSnapshot(snapshot: InstanceSnapshot): InstanceSnapshot {
  return {
    ...snapshot,
    tokenSubject: undefined,
    profile: stripCallerScopedProfile(snapshot.profile),
  };
}

function stripCallerScopedInstance(value: unknown): unknown {
  if (!value || typeof value !== "object" || !("profile" in value) || !value.profile || typeof value.profile !== "object") {
    return value;
  }
  return stripCallerScopedInstanceSnapshot(value as InstanceSnapshot);
}

/**
 * Keeps what the app started with, for a later start with no server. A snapshot for a
 * different user than the one stored means someone else signed in: everything kept for the
 * previous user is deleted first.
 */
export async function saveSnapshot(kind: SnapshotKind, user: string, value: unknown): Promise<void> {
  preloadedSnapshots.delete(kind);
  if (kind === "instance") lastInstance = { value };
  if (!isReadingCopyEnabled()) return;
  if (kind === "instance" && !viewWriteAllowed) {
    // The instance is known before the user is verified. Nothing is written for an
    // unverified or unauthenticated start, so it waits in memory until identity is confirmed.
    heldInstance = { value };
    return;
  }
  // Taken before anything is awaited: a sign-out that clears the copy while this write is
  // waiting, or while the stored account is being read, must stop it.
  let since = clearings;
  if (!(await copyIsUsable())) return;
  try {
    if (kind === "account") {
      const previous = await withStore<StoredSnapshot | undefined>(SNAPSHOT_STORE, "readonly", (store) => store.get("account"));
      if (!isStill(since)) return;
      if (previous && previous.user !== user) {
        const instanceToRestore = lastInstance ? { value: stripCallerScopedInstance(lastInstance.value) } : undefined;
        // Another account's copy goes first. That clearing is this write's own; if an extra
        // clearing ran concurrently (e.g. sign-out), abort rather than restoring a snapshot.
        await clearReadingCopy();
        if (clearings !== since + 1 || !isReadingCopyEnabled()) return;
        since = clearings;
        // Only public instance metadata (no caller-scoped admin/AI fields) is restored.
        if (instanceToRestore) void saveSnapshot("instance", "", instanceToRestore.value);
        if (viewWriteAllowed && viewUser === user) void syncImageCache(user);
      }
    }
    const snapshot: StoredSnapshot = { kind, user, savedAt: Date.now(), schema: SCHEMA, value };
    await withTransaction(SNAPSHOT_STORE, "readwrite", (transaction) => {
      // Decided as the transaction is made: a clearing that began earlier has already been
      // seen here, and one that begins later runs after this write and removes it.
      if (isStill(since) && (kind !== "instance" || viewWriteAllowed)) {
        transaction.objectStore(SNAPSHOT_STORE).put(snapshot);
      }
    });
    noteCopyChanged();
  } catch (error) {
    console.warn("Could not keep the reading copy snapshot:", error);
  }
}

/** Only sign-in can change the owner. Check and patch the existing copy in one transaction. */
export async function updateSnapshotTags(user: string, userTagsSetting: UserSetting_TagsSetting | undefined): Promise<boolean> {
  if (!isReadingCopyEnabled()) return true;
  const since = clearings;
  const update = (discard: boolean) =>
    withTransaction(SNAPSHOT_STORE, "readwrite", (transaction) => {
      const store = transaction.objectStore(SNAPSHOT_STORE);
      const request = store.get("account");
      request.onsuccess = () => {
        const snapshot: StoredSnapshot | undefined = request.result;
        if (!isStill(since) || !snapshot || snapshot.user !== user || !isCurrent(snapshot)) return;
        if (discard) store.delete("account");
        else store.put({ ...snapshot, value: { ...(snapshot.value as object), userTagsSetting } });
      };
    });

  try {
    if (!(await copyIsUsable())) return false;
    await update(false);
    noteCopyChanged();
    return true;
  } catch (error) {
    // If the new rules won't fit, don't start offline with stale rules. Leave views and drafts intact.
    console.warn("Could not update offline tag settings:", error);
    await update(true).catch((cause) => console.warn("Could not discard stale account snapshot:", cause));
    return false;
  }
}

const preloadedSnapshots = new Map<SnapshotKind, { since: number; promise: Promise<{ user: string; value: unknown } | undefined> }>();

/**
 * Starts reading the account and instance snapshots from IndexedDB as early as possible
 * (before React mounts) so snapshot-first startup hydrates without waiting on DB open.
 */
export function preloadSnapshots(): void {
  if (!isReadingCopyEnabled()) return;
  for (const kind of ["account", "instance"] as const) {
    if (!preloadedSnapshots.has(kind)) {
      const since = clearings;
      preloadedSnapshots.set(kind, { since, promise: readSnapshotFromDB(kind) });
    }
  }
}

async function readSnapshotFromDB<T>(kind: SnapshotKind): Promise<{ user: string; value: T } | undefined> {
  if (!isReadingCopyEnabled()) return undefined;
  // Taken first: any clearing from here on, this page's or another tab's, voids the read.
  const since = clearings;
  if (!(await copyIsUsable())) return undefined;
  try {
    const snapshot = await withStore<StoredSnapshot | undefined>(SNAPSHOT_STORE, "readonly", (store) => store.get(kind));
    // The copy may have been turned off or cleared while it was being read.
    if (!isStill(since)) return undefined;
    if (!snapshot || !isCurrent(snapshot) || !isFresh(snapshot.savedAt)) return undefined;
    return { user: snapshot.user, value: snapshot.value as T };
  } catch {
    return undefined;
  }
}

/** The snapshot to start from, or undefined when there is none worth showing. */
export async function loadSnapshot<T>(kind: SnapshotKind): Promise<{ user: string; value: T } | undefined> {
  const preloaded = preloadedSnapshots.get(kind);
  if (preloaded) {
    preloadedSnapshots.delete(kind);
    if (preloaded.since === clearings && isReadingCopyEnabled()) {
      return (await preloaded.promise) as { user: string; value: T } | undefined;
    }
  }
  return readSnapshotFromDB<T>(kind);
}

/**
 * Returns the persisted account owner on disk (even if the account snapshot is expired
 * beyond READING_COPY_MAX_AGE_MS), falling back across `SYNC_STATE_STORE`,
 * `MEMO_REPLICA_STORE`, and `VIEWS_STORE`. Used during server verification to detect
 * cross-account data before enabling caches.
 */
export async function getStoredAccountOwner(): Promise<string | undefined> {
  if (!canKeepReadingCopy()) return undefined;
  const since = clearings;
  if (!(await copyIsUsable())) return undefined;
  try {
    const snapshot = await withStore<StoredSnapshot | undefined>(SNAPSHOT_STORE, "readonly", (store) => store.get("account"));
    if (clearings !== since) return undefined;
    if (snapshot?.user) return snapshot.user;
    const syncKeys = await withStore<IDBValidKey[]>(SYNC_STATE_STORE, "readonly", (store) => store.getAllKeys());
    if (clearings !== since) return undefined;
    const firstKey = syncKeys?.find((key): key is string => typeof key === "string" && key.length > 0);
    if (firstKey) return firstKey;
    const replicaUser = await withTransaction<string | undefined>(MEMO_REPLICA_STORE, "readonly", (tx, done) => {
      const req = tx.objectStore(MEMO_REPLICA_STORE).index("user").openKeyCursor();
      req.onsuccess = () => {
        const cursor = req.result;
        if (!cursor) return;
        if (typeof cursor.key === "string" && cursor.key.length > 0) done(cursor.key);
        else cursor.continue();
      };
    });
    if (clearings !== since) return undefined;
    if (replicaUser) return replicaUser;
    const viewUserFound = await withTransaction<string | undefined>(VIEWS_STORE, "readonly", (tx, done) => {
      const req = tx.objectStore(VIEWS_STORE).openCursor();
      req.onsuccess = () => {
        const cursor = req.result;
        if (!cursor) return;
        const row = cursor.value as StoredView | undefined;
        if (row?.user) done(row.user);
        else cursor.continue();
      };
    });
    if (clearings !== since) return undefined;
    return viewUserFound;
  } catch {
    return undefined;
  }
}

// ---------------------------------------------------------------------------
// Views
// ---------------------------------------------------------------------------

let viewUser: string | undefined;
let viewWriteAllowed = false;
/** The instance snapshot of this start, held until a user is verified. */
let heldInstance: { value: unknown } | undefined;
/** The instance as last given to `saveSnapshot`, to keep it again after another account's copy was cleared. */
let lastInstance: { value: unknown } | undefined;
let restoring = 0;
/** Views written a moment ago. `dirty` says the view changed again since and is written once more. */
const pendingWrites = new Map<string, { timer: ReturnType<typeof setTimeout>; query: Query; dirty: boolean }>();

/**
 * Whose views are kept and restored. Passing `{ readOnly: true }` during snapshot cold boot
 * lets views restore from the stored reading copy while blocking writes until the server
 * verifies the active session identity.
 */
export function setReadingCopyUser(user: string | undefined, options?: { readOnly?: boolean }) {
  const previousUser = viewUser;
  const switchedUser = previousUser !== undefined && user !== previousUser;
  if (user === undefined || switchedUser) {
    clearings++;
    for (const { timer } of pendingWrites.values()) clearTimeout(timer);
    pendingWrites.clear();
    preloadedSnapshots.clear();
    heldInstance = undefined;
    lastInstance = user === undefined ? undefined : lastInstance ? { value: stripCallerScopedInstance(lastInstance.value) } : undefined;
  }
  viewUser = user;
  viewWriteAllowed = user !== undefined && !options?.readOnly;
  if (viewWriteAllowed && heldInstance) {
    const { value } = heldInstance;
    heldInstance = undefined;
    void saveSnapshot("instance", "", value);
  }
}

/** Whether writing user data to the reading copy (views and local replica) is currently permitted. */
export const isReadingCopyWritable = (user?: string): boolean =>
  viewWriteAllowed && isReadingCopyEnabled() && (user === undefined || viewUser === user);

const isPendingMemoData = (data: unknown) => {
  const name = (data as { name?: unknown } | null)?.name;
  return typeof name === "string" && name.startsWith(memoNamePrefix) && getPendingMemo(name) !== undefined;
};

async function writeView(query: Query) {
  const user = viewUser;
  const { data, dataUpdatedAt } = query.state;
  if (!user || !viewWriteAllowed || data === undefined || !isReadingCopyEnabled()) return;
  // A memo still in the outbox is not something the server has shown; it is kept there.
  if (isPendingMemoData(data)) return;
  const record: StoredView = {
    hash: query.queryHash,
    key: query.queryKey,
    data,
    updatedAt: dataUpdatedAt || Date.now(),
    user,
    schema: SCHEMA,
  };
  // Taken before the wait: a clearing that happens meanwhile voids this write.
  const since = clearings;
  if (!(await copyIsUsable())) return;
  try {
    await withTransaction(VIEWS_STORE, "readwrite", (transaction) => {
      if (isStill(since) && viewWriteAllowed && viewUser === user) {
        transaction.objectStore(VIEWS_STORE).put(record);
      }
    });
  } catch {
    // Data that cannot be stored, or a full disk: the view is simply not kept.
    return;
  }
  noteCopyChanged();
  if (++writesSinceTrim >= TRIM_AFTER_WRITES) void trimViews();
}

/**
 * Writes a view as soon as it has data, then at most once per delay while it keeps
 * changing. The first write is not held back: a view that has just loaded is the one a
 * reload a moment later needs.
 */
function scheduleWrite(query: Query) {
  if (!viewWriteAllowed) return;
  const pending = pendingWrites.get(query.queryHash);
  if (pending) {
    pending.dirty = true;
    return;
  }
  void writeView(query);
  const entry = {
    query,
    dirty: false,
    timer: setTimeout(() => {
      pendingWrites.delete(query.queryHash);
      if (entry.dirty) scheduleWrite(query);
    }, WRITE_DELAY_MS),
  };
  pendingWrites.set(query.queryHash, entry);
}

/**
 * Writes at once what changed since its last write. Called when the page is hidden or
 * closed, so nothing waits on a timer that will never fire.
 */
function flushWrites() {
  for (const { timer, query, dirty } of pendingWrites.values()) {
    clearTimeout(timer);
    if (dirty) void writeView(query);
  }
  pendingWrites.clear();
}

/**
 * Gives a view that has just been asked for the data it had last time, if it has none yet.
 * Online this shows the last version at once while the fresh one loads; with no server it
 * is all there is. The data keeps the time it was fetched, so it is refreshed as soon as it can be.
 */
async function restoreView(queryClient: QueryClient, query: Query) {
  const user = viewUser;
  if (!user || query.state.data !== undefined || !isReadingCopyEnabled()) return;
  // Taken first: any clearing from here on, this page's or another tab's, voids the read.
  const since = clearings;
  if (!(await copyIsUsable())) return;
  try {
    const record = await withStore<StoredView | undefined>(VIEWS_STORE, "readonly", (store) => store.get(query.queryHash));
    // The copy may have been turned off or cleared while it was being read.
    if (!isStill(since)) return;
    if (!record || record.user !== user || user !== viewUser || !isCurrent(record) || !isFresh(record.updatedAt)) return;
    // The server may have answered while the copy was being read.
    if (query.state.data !== undefined || queryClient.getQueryCache().get(query.queryHash) !== query) return;
    restoring++;
    try {
      queryClient.setQueryData(query.queryKey, record.data, { updatedAt: record.updatedAt });
    } finally {
      restoring--;
    }
  } catch {
    // No copy of this view.
  }
}

let activeQueryClient: QueryClient | undefined;

function forgetMemoInMemory(client: QueryClient, name: string) {
  for (const [key, data] of client.getQueriesData({ queryKey: ["memos"] })) {
    const next = withoutMemo(data, name);
    if (next !== data) client.setQueryData(key, next);
  }
}

/** Removes tombstoned or revoked memos from this tab's query cache, sibling tabs, and unmounted views in VIEWS_STORE. */
export async function purgeMemosFromViews(user: string, names: readonly string[]): Promise<void> {
  if (!user || names.length === 0) return;
  if (activeQueryClient && user === viewUser) {
    for (const name of names) {
      forgetMemoInMemory(activeQueryClient, name);
    }
  }
  if (!canKeepReadingCopy()) return;
  for (const name of names) {
    getClearingChannel()?.postMessage({ user, unavailableMemo: name });
  }
  try {
    await withTransaction(VIEWS_STORE, "readwrite", (transaction) => {
      const request = transaction.objectStore(VIEWS_STORE).openCursor();
      request.onsuccess = () => {
        const cursor = request.result;
        if (!cursor) return;
        const view = cursor.value as StoredView;
        if (view.user === user && view.key[0] === "memos") {
          let data = view.data;
          for (const name of names) {
            data = withoutMemo(data, name);
          }
          if (data !== view.data) cursor.update({ ...view, data });
        }
        cursor.continue();
      };
    });
  } catch {
    await clearReadingCopy();
  }
}

/** A confirmed deletion or refusal must also remove copies in views that are no longer mounted. */
export async function forgetUnavailableMemo(client: QueryClient, name: string) {
  forgetMemoInMemory(client, name);
  const user = viewUser;
  if (!user) return;
  await purgeMemosFromViews(user, [name]);
}

/** Drops views that are out of date, belong to another user or an incompatible schema, and the oldest beyond the cap. */
export async function trimViews(): Promise<void> {
  writesSinceTrim = 0;
  try {
    const all = (await withStore<StoredView[]>(VIEWS_STORE, "readonly", (store) => store.getAll())) ?? [];
    const keep = all
      .filter((record) => isCurrent(record) && isFresh(record.updatedAt) && (!viewUser || record.user === viewUser))
      .sort((a, b) => b.updatedAt - a.updatedAt)
      .slice(0, READING_COPY_MAX_VIEWS);
    const kept = new Set(keep.map((record) => record.hash));
    for (const record of all) {
      if (kept.has(record.hash)) continue;
      await withTransaction(VIEWS_STORE, "readwrite", (transaction) => {
        const store = transaction.objectStore(VIEWS_STORE);
        const read = store.get(record.hash);
        read.onsuccess = () => {
          // A view fetched again since the scan is a new record under the same key, and stays.
          if ((read.result as StoredView | undefined)?.updatedAt === record.updatedAt) store.delete(record.hash);
        };
      });
    }
  } catch {
    // Trimming is best effort.
  }
}

/**
 * Keeps the reading copy's views in step with the query cache: every view that gets data
 * is written, and every view that is created is given its last data. Started once, with
 * the app's query client.
 *
 * A view that leaves the cache is not deleted from the copy. The cache drops a view a few
 * minutes after its screen is left, and that is exactly a view worth keeping; what is kept
 * is bounded by age and count instead (see `trimViews`).
 */
export function startViewStore(queryClient: QueryClient): () => void {
  activeQueryClient = queryClient;
  // Listening from the start, so a sign-out in another tab is heard here.
  const channel = getClearingChannel();
  const onMessage = (event: MessageEvent) => {
    if (event.data?.user === viewUser && typeof event.data?.unavailableMemo === "string") {
      forgetMemoInMemory(queryClient, event.data.unavailableMemo);
    }
  };
  channel?.addEventListener("message", onMessage);
  const unsubscribe = queryClient.getQueryCache().subscribe((event) => {
    const { query } = event;
    if (!isStoredQuery(query.queryKey)) return;
    if (event.type === "added") {
      void restoreView(queryClient, query);
    } else if (event.type === "removed") {
      const entry = pendingWrites.get(query.queryHash);
      if (entry?.query === query) {
        clearTimeout(entry.timer);
        pendingWrites.delete(query.queryHash);
        if (entry.dirty) void writeView(query);
      }
    } else if (event.type === "updated" && event.action.type === "success") {
      // Data just read back from the copy does not need writing again.
      if (restoring === 0) scheduleWrite(query);
    }
  });
  const handleVisibility = () => {
    if (document.visibilityState === "hidden") flushWrites();
  };
  if (typeof window !== "undefined") {
    window.addEventListener("pagehide", flushWrites);
    document.addEventListener("visibilitychange", handleVisibility);
  }
  return () => {
    if (activeQueryClient === queryClient) activeQueryClient = undefined;
    unsubscribe();
    channel?.removeEventListener("message", onMessage);
    if (typeof window !== "undefined") {
      window.removeEventListener("pagehide", flushWrites);
      document.removeEventListener("visibilitychange", handleVisibility);
    }
  };
}

// ---------------------------------------------------------------------------
// Images and clearing
// ---------------------------------------------------------------------------

const MEDIA_EPOCH_KEY = "/sw.js?media-cache-epoch";

function notifyServiceWorkerClearMediaCaches(): void {
  if (typeof navigator === "undefined" || !("serviceWorker" in navigator)) return;
  const controller = navigator.serviceWorker.controller;
  controller?.postMessage({ type: "CLEAR_MEDIA_CACHES" });
  void navigator.serviceWorker
    .getRegistration()
    .then((registration) => {
      if (registration?.active && registration.active !== controller) {
        registration.active.postMessage({ type: "CLEAR_MEDIA_CACHES" });
      }
    })
    .catch(() => undefined);
}

async function measureCache(name: string) {
  // Only the worker with Web Locks support can populate this cache. Inspecting an
  // empty cache must not create it: its existence enables offline media storage.
  const cache =
    typeof caches !== "undefined" && navigator.locks
      ? await navigator.locks.request(name, { mode: "shared" }, async () => ((await caches.has(name)) ? caches.open(name) : undefined))
      : undefined;
  let count = 0;
  let bytes = 0;
  if (cache) {
    for (const key of await cache.keys()) {
      const parsed = new URL(key.url);
      if (`${parsed.pathname}${parsed.search}` === MEDIA_EPOCH_KEY) continue;
      const response = await cache.match(key);
      if (!response) continue;
      const length = Number(response.headers.get("content-length"));
      bytes += Number.isFinite(length) && length > 0 ? length : (await response.blob()).size;
      count++;
    }
  }
  return { count, bytes };
}

/** Aggregates both `memos-images` and `memos-attachments` caches under the media storage fields. */
async function measureMediaCaches() {
  const [images, attachments] = await Promise.all([measureCache(IMAGE_CACHE), measureCache(ATTACHMENT_CACHE)]);
  return {
    imageCount: images.count + attachments.count,
    imageBytes: images.bytes + attachments.bytes,
  };
}

/** Estimates stored payload sizes; counts each memo once even when several views or the local replica contain it. */
export async function measureReadingCopy(user: string) {
  if (!(await copyIsUsable())) throw new Error("Reading copy is closed until its clearing finishes");
  const since = clearings;
  const [views, snapshots, replicaRows, media] = await Promise.all([
    withStore<StoredView[]>(VIEWS_STORE, "readonly", (store) => store.getAll()),
    withStore<StoredSnapshot[]>(SNAPSHOT_STORE, "readonly", (store) => store.getAll()),
    withStore<{ user: string; memo?: { name?: string; parent?: string } }[]>(MEMO_REPLICA_STORE, "readonly", (store) => store.getAll()),
    measureMediaCaches(),
  ]);
  if (user !== viewUser || since !== clearings || snapshots?.some((s) => s.kind === "account" && s.user !== user)) {
    throw new Error("Reading copy changed while measuring");
  }
  const memos = new Set<string>();
  const comments = new Set<string>();
  const encoder = new TextEncoder();
  // IndexedDB has no per-store byte counter. Estimate the UTF-8 record size,
  // including repeated list entries and metadata, separately from unique counts.
  const recordBytes = (value: unknown) => {
    const json = JSON.stringify(value, (_, field) => {
      if (field instanceof Map) return Array.from(field.entries());
      return typeof field === "bigint" ? field.toString() : field;
    });
    return encoder.encode(json).byteLength;
  };
  let dataBytes = 0;
  for (const snapshot of snapshots ?? []) dataBytes += recordBytes(snapshot);
  for (const view of views ?? []) {
    if (view.user !== user) continue;
    dataBytes += recordBytes(view);
    if (view.key[0] !== "memos" || !isFresh(view.updatedAt) || !isCurrent(view)) continue;
    for (const memo of memosInQueryData(view.data)) {
      if (memo?.name?.startsWith(memoNamePrefix)) (memo.parent ? comments : memos).add(memo.name);
    }
  }
  for (const row of replicaRows ?? []) {
    if (row.user !== user) continue;
    dataBytes += recordBytes(row);
    if (row.memo?.name?.startsWith(memoNamePrefix)) (row.memo.parent ? comments : memos).add(row.memo.name);
  }
  return { dataBytes, memoCount: memos.size, commentCount: comments.size, ...media };
}

// The worker takes the same lock while obtaining a handle. A deletion cannot fall
// between its existence check and open(), which would recreate the cache.
async function setCacheEnabled(name: string, user: string | undefined, since?: number): Promise<void> {
  const change = async () => {
    if (!user || !isReadingCopyEnabled()) {
      await caches.delete(name);
      return;
    }
    // Re-check clearing generation and verified write permission inside the lock so a
    // sign-out, account switch, or unverified snapshot-boot toggle cannot recreate caches.
    if ((since !== undefined && !isStill(since)) || !viewWriteAllowed || viewUser !== user) {
      return;
    }
    const prefix = `${user}:`;
    const existing = (await caches.has(name)) ? await caches.open(name) : undefined;
    const epochResponse = existing ? await existing.match(MEDIA_EPOCH_KEY) : undefined;
    const epochText = epochResponse ? await epochResponse.text().catch(() => "") : "";
    const matchesOwner = epochText.startsWith(prefix) && epochText.length > prefix.length;
    if (!matchesOwner) {
      if (existing) {
        notifyServiceWorkerClearMediaCaches();
        await caches.delete(name);
      }
      const cache = await caches.open(name);
      try {
        await cache.put(MEDIA_EPOCH_KEY, new Response(`${prefix}${newResourceId()}`, { headers: { "content-type": "text/plain" } }));
      } catch (error) {
        // Never leave an un-nonced media cache open if storing the session nonce fails.
        await caches.delete(name).catch(() => undefined);
        throw error;
      }
    }
  };
  if (navigator.locks) await navigator.locks.request(name, change);
  else await change();
}

async function setMediaCachesEnabled(user: string | undefined): Promise<void> {
  const enabling = Boolean(user && isReadingCopyEnabled());
  if (enabling) {
    if (!viewWriteAllowed || viewUser !== user) return;
    const since = clearings;
    if (!(await copyIsUsable()) || !isStill(since) || !viewWriteAllowed || viewUser !== user) return;
    await Promise.all([setCacheEnabled(IMAGE_CACHE, user, since), setCacheEnabled(ATTACHMENT_CACHE, user, since)]);
    return;
  }
  notifyServiceWorkerClearMediaCaches();
  await Promise.all([setCacheEnabled(IMAGE_CACHE, undefined), setCacheEnabled(ATTACHMENT_CACHE, undefined)]);
}

/**
 * Turns the image and attachment caches on or off to match the reading copy and binds
 * their epoch marker to the verified user. The service worker fills these caches only
 * while they exist, so creating, rotating, and deleting them here is the whole switch.
 */
export async function syncImageCache(user: string | undefined): Promise<void> {
  if (typeof caches === "undefined") return;
  try {
    await setMediaCachesEnabled(user);
  } catch {
    // No Cache Storage here.
  }
}

/**
 * Deletes the whole reading copy: the snapshots, the views, the local replica and the cached
 * attachments. The app shell, which holds no user data, and the outbox stay.
 */
export function clearReadingCopy(): Promise<void> {
  return runClearing(false);
}

function clearRetryAfterStorageKeys(): void {
  try {
    const keys: string[] = [];
    for (let i = 0; i < localStorage.length; i++) {
      const key = localStorage.key(i);
      if (key && (key.startsWith(OUTBOX_RETRY_KEY_PREFIX) || key.startsWith(MUTATION_RETRY_KEY_PREFIX))) {
        keys.push(key);
      }
    }
    for (const key of keys) localStorage.removeItem(key);
  } catch {
    // No localStorage available.
  }
}

/**
 * Clears the copy. `recovering` finishes a clearing that was announced before and left
 * undone: it voids nothing new, so work that waited for it goes ahead on the emptied copy.
 */
async function runClearing(recovering: boolean): Promise<void> {
  if (!recovering) {
    clearings++;
    preloadedSnapshots.clear();
    heldInstance = undefined;
    lastInstance = undefined;
    clearRetryAfterStorageKeys();
    notifyCleared();
    // The other tabs hold the same copy. Their reads and writes under way must not bring it back.
    getClearingChannel()?.postMessage("cleared");
  }
  markClearing(true);
  for (const { timer } of pendingWrites.values()) clearTimeout(timer);
  pendingWrites.clear();
  // Each part by itself: one that cannot be cleared must not keep the others from being
  // cleared. Where there is no database or no cache storage, nothing was kept there.
  const hasDatabase = typeof indexedDB !== "undefined";
  const work = Promise.allSettled([
    hasDatabase ? withStore(VIEWS_STORE, "readwrite", (store) => store.clear()) : undefined,
    hasDatabase ? withStore(SNAPSHOT_STORE, "readwrite", (store) => store.clear()) : undefined,
    hasDatabase ? withStore(MEMO_REPLICA_STORE, "readwrite", (store) => store.clear()) : undefined,
    hasDatabase ? withStore(SYNC_STATE_STORE, "readwrite", (store) => store.clear()) : undefined,
    typeof caches !== "undefined" ? setMediaCachesEnabled(undefined) : undefined,
  ]);
  clearingsUnderWay.add(work);
  const results = await work;
  clearingsUnderWay.delete(work);
  if (!results.every((result) => result.status === "fulfilled")) clearingFailed = true;
  // The mark comes off only once no clearing is under way and none of them failed: one
  // that succeeded must not take it off for another that did not. Otherwise it stays, and
  // the copy stays closed until a later try succeeds.
  if (clearingsUnderWay.size === 0) {
    if (!clearingFailed) markClearing(false);
    clearingFailed = false;
  }
  noteCopyChanged();
}

/** Test seam: forgets everything held in memory, as a fresh page load would. */
export function resetReadingCopyForTests() {
  activeQueryClient = undefined;
  preloadedSnapshots.clear();
  recovery = undefined;
  clearingsUnderWay.clear();
  clearingFailed = false;
  writesSinceTrim = 0;
  changeListeners.clear();
  clearListeners.clear();
  viewUser = undefined;
  viewWriteAllowed = false;
  heldInstance = undefined;
  lastInstance = undefined;
  restoring = 0;
  for (const { timer } of pendingWrites.values()) clearTimeout(timer);
  pendingWrites.clear();
}
