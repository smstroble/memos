import { useQueryClient } from "@tanstack/react-query";
import { useCallback, useEffect, useMemo, useRef, useState, useSyncExternalStore } from "react";
import { useMutationOutboxRecords, useOutboxUser } from "@/hooks/useLocalQuery";
import { applyCreatedMemo, memoKeys, patchMemoInCollectionQueries } from "@/hooks/useMemoQueries";
import { useReachability } from "@/hooks/useReachability";
import { userKeys, userUsageQueryOptions } from "@/hooks/useUserQueries";
import { uploadWithSpec } from "@/lib/attachment-upload";
import { getDevicePreferences, subscribeDevicePreferences } from "@/lib/device-preferences";
import { getErrorMessage } from "@/lib/error";
import {
  discardMutationRecord,
  getMutationOutboxRecords,
  isMutationOutboxAvailable,
  loadMutationOutbox,
  type MutationOutboxRecord,
  retryMutationRecord,
  setMutationOutboxUser,
  subscribeMutationOutbox,
  subscribeMutationOutboxElsewhere,
} from "@/lib/offline/mutation-outbox";
import { requestMutationOutboxDrain, startMutationOutboxDrain } from "@/lib/offline/mutation-outbox-drain";
import {
  discardOutboxRecord,
  getOutboxItems,
  isOutboxAvailable,
  loadOutbox,
  memoNameOf,
  type OutboxItem,
  retryOutboxRecord,
  setOutboxUser,
  subscribeOutbox,
  subscribeOutboxElsewhere,
} from "@/lib/offline/outbox";
import { requestOutboxDrain, startOutboxDrain } from "@/lib/offline/outbox-drain";
import { getPendingFilesVersion, subscribePendingFiles } from "@/lib/offline/pending-files";
import { getReachability, onReachable, subscribeReachability } from "@/lib/offline/reachability";
import { forgetUnavailableMemo } from "@/lib/offline/reading-copy";
import { onServiceWorkerSyncWakeup } from "@/lib/offline/register-sw";
import { deleteReplicaMemos, getBaseReplicaMemo, loadReplica, syncReplica, upsertReplicaMemos } from "@/lib/offline/replica";
import { showErrorToast, toast } from "@/lib/toast";
import type { Memo } from "@/types/proto/api/memo_service_pb";
import { translate } from "@/utils/i18n";

export { useMutationOutboxRecords, useOutboxUser };

/** The current user's unsent memos, oldest first. */
export function useOutboxItems(): OutboxItem[] {
  return useSyncExternalStore(subscribeOutbox, getOutboxItems, getOutboxItems);
}

/** Whether the browser's durable mutation outbox is currently available for offline edits/deletes. */
export function useMutationOutboxAvailable(): boolean {
  return useSyncExternalStore(subscribeMutationOutbox, isMutationOutboxAvailable, isMutationOutboxAvailable);
}

/** Subscribes to local pending attachment blob URL changes so attachment rows/galleries re-render when bytes settle. */
export function usePendingFilesVersion(): number {
  return useSyncExternalStore(subscribePendingFiles, getPendingFilesVersion, getPendingFilesVersion);
}

/** The outbox item behind a memo that has not been sent yet, or undefined for any other memo. */
export function usePendingMemo(name: string): OutboxItem | undefined {
  const getSnapshot = useCallback(() => getOutboxItems().find((item) => item.memo.name === name), [name]);
  return useSyncExternalStore(subscribeOutbox, getSnapshot, getSnapshot);
}

/** The queued offline mutation (edit/delete) for an existing server memo, if any. */
export function usePendingMutation(name: string): MutationOutboxRecord | undefined {
  const getSnapshot = useCallback(() => getMutationOutboxRecords().find((record) => record.memoName === name), [name]);
  return useSyncExternalStore(subscribeMutationOutbox, getSnapshot, getSnapshot);
}

const NO_COMMENTS: Memo[] = [];

/** The current user's unsent comments on one memo, oldest first. */
export function usePendingComments(parent: string | undefined): Memo[] {
  const items = useOutboxItems();
  return useMemo(() => {
    const comments = parent ? items.filter((item) => item.memo.parent === parent).map((item) => item.memo) : NO_COMMENTS;
    return comments.length > 0 ? comments : NO_COMMENTS;
  }, [items, parent]);
}

/**
 * A memo saved while the server answers is in the outbox for a moment on its way there.
 * Saying "waiting to sync" for that moment would flash on every save, so a memo only counts
 * as waiting once it has been there this long, or at once while the server is unreachable.
 */
const SETTLE_MS = 1500;

/** True once `since` is at least SETTLE_MS in the past. Re-renders when that moment comes. */
function useSettled(since: number | undefined): boolean {
  const [, tick] = useState(0);
  const remaining = since === undefined ? undefined : since + SETTLE_MS - Date.now();
  useEffect(() => {
    if (remaining === undefined || remaining <= 0) return;
    const timer = setTimeout(() => tick((value) => value + 1), remaining);
    return () => clearTimeout(timer);
  }, [remaining]);
  return remaining !== undefined && remaining <= 0;
}

/** Whether a queued create or mutation should be marked as waiting: see SETTLE_MS. */
export function useShowsAsWaiting(entry: OutboxItem | MutationOutboxRecord | undefined): boolean {
  const unreachable = useReachability() === "unreachable";
  const since = entry ? ("record" in entry ? entry.record.createdAt : (entry.createdAt ?? entry.clientWriteTime)) : undefined;
  const settled = useSettled(since);
  return Boolean(entry) && (unreachable || settled);
}

export interface SyncStatus {
  /** What to tell the user, in one word: nothing, offline, memos waiting, or memos that need them. */
  kind: "synced" | "offline" | "waiting" | "failed";
  /** Memos and changes saved on this device that will sync by themselves. */
  waiting: number;
  /** Memos the server did not accept, which need the user. */
  failed: number;
  items: OutboxItem[];
  mutations: MutationOutboxRecord[];
}

/** The one status the app shows: is it offline, and is anything waiting or stuck. */
export function useSyncStatus(): SyncStatus {
  const items = useOutboxItems();
  const mutations = useMutationOutboxRecords();
  const unreachable = useReachability() === "unreachable";
  const failed = items.filter((item) => item.record.state === "rejected").length + mutations.filter((m) => m.state === "rejected").length;
  const queuedCreates = items.filter((item) => item.record.state !== "rejected");
  const queuedMutations = mutations.filter((m) => m.state !== "rejected");
  const times = [...queuedCreates.map((item) => item.record.createdAt), ...queuedMutations.map((m) => m.createdAt ?? m.clientWriteTime)];
  const oldestPendingAt = times.length > 0 ? Math.min(...times) : undefined;
  const settled = useSettled(oldestPendingAt);
  const waiting = queuedCreates.length + queuedMutations.length;
  const kind = unreachable ? "offline" : failed > 0 ? "failed" : waiting > 0 && settled ? "waiting" : "synced";
  return { kind, waiting, failed, items, mutations };
}

/** What the user can do with an unsent memo or queued mutation. */
export function useOutboxActions() {
  const queryClient = useQueryClient();
  return {
    /** Puts a rejected memo back in the queue and sends. */
    retry: useCallback(async (id: string) => {
      await retryOutboxRecord(id);
      requestOutboxDrain();
    }, []),
    /** Removes an unsent memo for good, with the comments queued on it. */
    discard: useCallback(
      async (id: string) => {
        try {
          await discardOutboxRecord(id);
          requestOutboxDrain();
        } catch (error) {
          // The dialog that asked stays open to try again, and says why it is still there.
          showErrorToast(getErrorMessage(error));
          throw error;
        }
        // Its page may have read it from the outbox into the detail cache.
        queryClient.removeQueries({ queryKey: memoKeys.detail(memoNameOf(id)), exact: true });
      },
      [queryClient],
    ),
    /** Puts a rejected edit/delete mutation back in the queue and sends. */
    retryMutation: useCallback(async (memoName: string) => {
      await retryMutationRecord(memoName);
    }, []),
    /** Discards a queued or rejected edit/delete mutation and restores the server-confirmed base memo. */
    discardMutation: useCallback(
      async (memoName: string) => {
        try {
          await discardMutationRecord(memoName);
        } catch (error) {
          showErrorToast(getErrorMessage(error));
          return;
        }
        const base = getBaseReplicaMemo(memoName);
        if (base) {
          queryClient.setQueryData(memoKeys.detail(memoName), base);
        } else {
          void queryClient.invalidateQueries({ queryKey: memoKeys.detail(memoName), exact: true });
        }
        void queryClient.invalidateQueries({ queryKey: memoKeys.lists() });
        void queryClient.invalidateQueries({ queryKey: userKeys.stats() });
      },
      [queryClient],
    ),
    /** Tries to sync everything that is waiting, now. */
    syncNow: useCallback(() => {
      requestOutboxDrain();
      requestMutationOutboxDrain();
    }, []),
  };
}

/**
 * Runs the outbox, mutation outbox, and local replica delta sync for the signed-in user.
 * Local reads hydrate immediately (including snapshot cold boot), while network drains and
 * server replica sync wait until `verified` confirms the active server session identity.
 */
export function useOutboxRuntime(user: string | undefined, verified = true) {
  const queryClient = useQueryClient();
  // One spell without the server: whether there was one, and how many memos synced after it.
  const spell = useRef({ offline: false, synced: 0 });

  // When the server is back and everything that waited has synced, say so once. A connection
  // that dropped and returned with nothing waiting stays silent.
  useEffect(() => {
    if (!user) return;
    const check = () => {
      if (getReachability() === "unreachable") {
        spell.current.offline = true;
        return;
      }
      if (!spell.current.offline) return;
      if (
        getOutboxItems().some((item) => item.record.state !== "rejected") ||
        getMutationOutboxRecords().some((record) => record.state !== "rejected")
      ) {
        return;
      }
      const { synced } = spell.current;
      spell.current = { offline: false, synced: 0 };
      if (synced > 0) toast.add({ title: translate("offline.back-online", { count: synced }), type: "success" });
    };
    check();
    const stops = [subscribeReachability(check), subscribeOutbox(check), subscribeMutationOutbox(check)];
    return () => stops.forEach((stopListening) => stopListening());
  }, [user]);

  useEffect(() => {
    setOutboxUser(user);
    setMutationOutboxUser(user);
    if (user) {
      void Promise.all([loadOutbox(), loadMutationOutbox()]);
    }
  }, [user]);

  // Load the normalized local replica immediately for offline reads, and delta-sync only
  // once the active session identity has been verified against the server. Also reload/sync
  // if the user toggles "Keep memos on this device" back on during the session.
  useEffect(() => {
    if (!user) {
      void loadReplica(undefined);
      return;
    }
    let cancelled = false;
    const loadAndSync = () => {
      void loadReplica(user).then(() => {
        if (!cancelled && verified && getReachability() === "online") void syncReplica(user);
      });
    };
    loadAndSync();
    let kept = getDevicePreferences().keepOnDevice;
    const stopPrefs = subscribeDevicePreferences(() => {
      const keep = getDevicePreferences().keepOnDevice;
      if (keep && !kept) loadAndSync();
      kept = keep;
    });
    if (!verified) {
      return () => {
        cancelled = true;
        stopPrefs();
      };
    }
    const stopReachable = onReachable(() => {
      if (!cancelled) void syncReplica(user);
    });
    const onVisible = () => {
      if (!cancelled && document.visibilityState === "visible" && getReachability() === "online") {
        void syncReplica(user);
      }
    };
    document.addEventListener("visibilitychange", onVisible);
    return () => {
      cancelled = true;
      stopPrefs();
      stopReachable();
      document.removeEventListener("visibilitychange", onVisible);
    };
  }, [user, verified]);

  // The user's size limits, so a memo that is too large is refused when it is saved and not
  // hours later from the queue. Failing to learn them only means the server decides.
  useEffect(() => {
    if (user && verified) void queryClient.prefetchQuery({ ...userUsageQueryOptions(user), staleTime: 5 * 60 * 1000 });
  }, [user, verified, queryClient]);

  // A memo or mutation another tab sent is in that tab's caches, not in this one's: fetch what changed.
  useEffect(() => {
    if (!user || !verified) return;
    const refreshCaches = () => {
      void syncReplica(user);
      void queryClient.invalidateQueries({ queryKey: memoKeys.all });
      void queryClient.invalidateQueries({ queryKey: userKeys.stats() });
    };
    const stopCreateElsewhere = subscribeOutboxElsewhere((removed) => {
      if (removed.length > 0) refreshCaches();
    });
    const stopMutationElsewhere = subscribeMutationOutboxElsewhere(({ removed }) => {
      if (removed.length > 0) refreshCaches();
    });
    return () => {
      stopCreateElsewhere();
      stopMutationElsewhere();
    };
  }, [user, verified, queryClient]);

  // The outboxes could not be read at the start, when another tab held the database for a
  // moment. Each time the tab is shown again they are read once more, until they can be.
  useEffect(() => {
    if (!user) return;
    const retry = () => {
      if (document.visibilityState !== "visible") return;
      if (!isOutboxAvailable()) {
        void loadOutbox().then(() => {
          if (verified && isOutboxAvailable()) requestOutboxDrain();
        });
      }
      if (!isMutationOutboxAvailable()) {
        void loadMutationOutbox().then(() => {
          if (verified && isMutationOutboxAvailable()) requestMutationOutboxDrain();
        });
      }
    };
    document.addEventListener("visibilitychange", retry);
    return () => document.removeEventListener("visibilitychange", retry);
  }, [user, verified]);

  // Start server-mutating drains and SW sync wakeups only after server identity verification.
  useEffect(() => {
    if (!user || !verified) return;
    let stopCreateDrain: (() => void) | undefined;
    let stopMutationDrain: (() => void) | undefined;
    let cancelled = false;
    void Promise.all([loadOutbox(), loadMutationOutbox()]).then(() => {
      if (cancelled) return;
      stopCreateDrain = startOutboxDrain({
        onSent: async (memo) => {
          if (spell.current.offline) spell.current.synced++;
          await applyCreatedMemo(queryClient, memo, memo.parent);
        },
        onSettled: () => requestMutationOutboxDrain(),
        upload: (spec, file) => uploadWithSpec(spec, file),
      });
      stopMutationDrain = startMutationOutboxDrain({
        onCommitted: () => {
          if (spell.current.offline) spell.current.synced++;
        },
        onUpdated: async (memo) => {
          if (memo.creator === user) await upsertReplicaMemos(user, [memo]);
          queryClient.setQueryData(memoKeys.detail(memo.name), memo);
          patchMemoInCollectionQueries(queryClient, memo);
          if (memo.parent) {
            void queryClient.invalidateQueries({ queryKey: memoKeys.comments(memo.parent) });
            void queryClient.invalidateQueries({ queryKey: memoKeys.detail(memo.parent) });
          }
          void queryClient.invalidateQueries({ queryKey: memoKeys.lists() });
          void queryClient.invalidateQueries({ queryKey: userKeys.stats() });
        },
        onDeleted: async (memoName) => {
          const priorParent =
            getBaseReplicaMemo(memoName)?.parent ?? queryClient.getQueryData<Memo | null>(memoKeys.detail(memoName))?.parent;
          // Reconcile against the server's change log BEFORE the delete record leaves the outbox:
          // - If the server deleted the memo, delta sync applies its DELETE tombstone.
          // - If LWW skipped deletion because a newer edit exists, delta sync keeps/updates the
          //   surviving memo in the replica (even if an SSE wakeup already consumed that change).
          // - If syncReplica could not run (network dropped right after DeleteMemo or keepOnDevice
          //   is disabled), remove the memo locally so confirmed server deletes never resurrect;
          //   an LWW-surviving memo will still be restored on the next online delta sync.
          const synced = await syncReplica(user);
          const surviving = synced ? getBaseReplicaMemo(memoName) : undefined;
          if (synced && surviving) {
            queryClient.setQueryData(memoKeys.detail(memoName), surviving);
            patchMemoInCollectionQueries(queryClient, surviving);
          } else {
            if (!synced) await deleteReplicaMemos([memoName]);
            await forgetUnavailableMemo(queryClient, memoName);
          }
          // Always invalidate detail (including when keepOnDevice is off or sync failed so
          // LWW-surviving memos and deleted memos both settle to authoritative server truth),
          // plus any parent comment thread and count.
          void queryClient.invalidateQueries({ queryKey: memoKeys.detail(memoName) });
          const parentName = surviving?.parent ?? priorParent;
          if (parentName) {
            void queryClient.invalidateQueries({ queryKey: memoKeys.comments(parentName) });
            void queryClient.invalidateQueries({ queryKey: memoKeys.detail(parentName) });
          }
          void queryClient.invalidateQueries({ queryKey: memoKeys.lists() });
          void queryClient.invalidateQueries({ queryKey: userKeys.stats() });
        },
      });
    });
    const stopSwWakeup = onServiceWorkerSyncWakeup(() => {
      requestOutboxDrain();
      requestMutationOutboxDrain();
      void syncReplica(user);
    });
    return () => {
      cancelled = true;
      stopCreateDrain?.();
      stopMutationDrain?.();
      stopSwWakeup();
    };
  }, [user, verified, queryClient]);
}
