import { useQueryClient } from "@tanstack/react-query";
import { useCallback, useEffect, useMemo, useRef, useState, useSyncExternalStore } from "react";
import { applyCreatedMemo, memoKeys } from "@/hooks/useMemoQueries";
import { useReachability } from "@/hooks/useReachability";
import { userKeys, userUsageQueryOptions } from "@/hooks/useUserQueries";
import { uploadWithSpec } from "@/lib/attachment-upload";
import { getErrorMessage } from "@/lib/error";
import {
  getMutationOutboxRecords,
  loadMutationOutbox,
  type MutationOutboxRecord,
  requestMutationOutboxDrain,
  setMutationOutboxUser,
  startMutationOutboxDrain,
  subscribeMutationOutbox,
} from "@/lib/offline/mutation-outbox";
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
import { getReachability, onReachable, subscribeReachability } from "@/lib/offline/reachability";
import { forgetUnavailableMemo } from "@/lib/offline/reading-copy";
import { onServiceWorkerSyncWakeup } from "@/lib/offline/register-sw";
import { deleteReplicaMemos, loadReplica, syncReplica, upsertReplicaMemos } from "@/lib/offline/replica";
import { showErrorToast, toast } from "@/lib/toast";
import type { Memo } from "@/types/proto/api/memo_service_pb";
import { translate } from "@/utils/i18n";

/** The current user's unsent memos, oldest first. */
export function useOutboxItems(): OutboxItem[] {
  return useSyncExternalStore(subscribeOutbox, getOutboxItems, getOutboxItems);
}

/** The current user's unsent edits and deletes on existing memos, oldest first. */
export function useMutationOutboxRecords(): MutationOutboxRecord[] {
  return useSyncExternalStore(subscribeMutationOutbox, getMutationOutboxRecords, getMutationOutboxRecords);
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

/** Whether a memo in the outbox should be marked as waiting: see SETTLE_MS. */
export function useShowsAsWaiting(item: OutboxItem | undefined): boolean {
  const unreachable = useReachability() === "unreachable";
  const settled = useSettled(item?.record.createdAt);
  return Boolean(item) && (unreachable || settled);
}

export interface SyncStatus {
  /** What to tell the user, in one word: nothing, offline, memos waiting, or memos that need them. */
  kind: "synced" | "offline" | "waiting" | "failed";
  /** Memos and changes saved on this device that will sync by themselves. */
  waiting: number;
  /** Memos the server did not accept, which need the user. */
  failed: number;
  items: OutboxItem[];
}

/** The one status the app shows: is it offline, and is anything waiting or stuck. */
export function useSyncStatus(): SyncStatus {
  const items = useOutboxItems();
  const mutations = useMutationOutboxRecords();
  const unreachable = useReachability() === "unreachable";
  const failed = items.filter((item) => item.record.state === "rejected").length + mutations.filter((m) => m.state === "rejected").length;
  const queuedCreates = items.filter((item) => item.record.state !== "rejected");
  const queuedMutations = mutations.filter((m) => m.state !== "rejected");
  const oldestPendingAt = useMemo(() => {
    const times = [queuedCreates[0]?.record.createdAt, queuedMutations[0]?.clientWriteTime].filter((t): t is number => t !== undefined);
    return times.length > 0 ? Math.min(...times) : undefined;
  }, [queuedCreates, queuedMutations]);
  const settled = useSettled(oldestPendingAt);
  const waiting = queuedCreates.length + queuedMutations.length;
  const kind = unreachable ? "offline" : failed > 0 ? "failed" : waiting > 0 && settled ? "waiting" : "synced";
  return { kind, waiting, failed, items };
}

/** What the user can do with an unsent memo. */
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
    /** Tries to sync everything that is waiting, now. */
    syncNow: useCallback(() => {
      requestOutboxDrain();
      requestMutationOutboxDrain();
    }, []),
  };
}

/**
 * Runs the outbox, mutation outbox, and local replica delta sync for the signed-in user.
 * Mounted once, at the root.
 */
export function useOutboxRuntime(user: string | undefined) {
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
  }, [user]);

  // Load the normalized local replica immediately and delta-sync in the background whenever online.
  useEffect(() => {
    if (!user) {
      void loadReplica(undefined);
      return;
    }
    void loadReplica(user).then(() => {
      if (getReachability() === "online") void syncReplica(user);
    });
    const stopReachable = onReachable(() => void syncReplica(user));
    const onVisible = () => {
      if (document.visibilityState === "visible" && getReachability() === "online") {
        void syncReplica(user);
      }
    };
    document.addEventListener("visibilitychange", onVisible);
    return () => {
      stopReachable();
      document.removeEventListener("visibilitychange", onVisible);
    };
  }, [user]);

  // The user's size limits, so a memo that is too large is refused when it is saved and not
  // hours later from the queue. Failing to learn them only means the server decides.
  useEffect(() => {
    if (user) void queryClient.prefetchQuery({ ...userUsageQueryOptions(user), staleTime: 5 * 60 * 1000 });
  }, [user, queryClient]);

  // A memo another tab sent is in that tab's caches, not in this one's: fetch what changed.
  useEffect(() => {
    if (!user) return;
    return subscribeOutboxElsewhere((removed) => {
      if (removed.length === 0) return;
      void syncReplica(user);
      void queryClient.invalidateQueries({ queryKey: memoKeys.all });
      void queryClient.invalidateQueries({ queryKey: userKeys.stats() });
    });
  }, [user, queryClient]);

  // The outbox could not be read at the start, when another tab held the database for a
  // moment. Each time the tab is shown again it is read once more, until it can be.
  useEffect(() => {
    if (!user) return;
    const retry = () => {
      if (document.visibilityState !== "visible" || isOutboxAvailable()) return;
      // What it finds is sent: the drain's own look, at this same moment, came too early.
      void loadOutbox().then(() => {
        if (isOutboxAvailable()) requestOutboxDrain();
      });
    };
    document.addEventListener("visibilitychange", retry);
    return () => document.removeEventListener("visibilitychange", retry);
  }, [user]);

  useEffect(() => {
    if (!user) return;
    let stopCreateDrain: (() => void) | undefined;
    let stopMutationDrain: (() => void) | undefined;
    let cancelled = false;
    void Promise.all([loadOutbox(), loadMutationOutbox()]).then(() => {
      if (cancelled) return;
      stopCreateDrain = startOutboxDrain({
        onSent: async (memo) => {
          if (spell.current.offline) spell.current.synced++;
          await upsertReplicaMemos(user, [memo]);
          return applyCreatedMemo(queryClient, memo, memo.parent);
        },
        upload: (spec, file) => uploadWithSpec(spec, file),
      });
      stopMutationDrain = startMutationOutboxDrain({
        onUpdated: async (memo) => {
          if (spell.current.offline) spell.current.synced++;
          await upsertReplicaMemos(user, [memo]);
          queryClient.setQueryData(memoKeys.detail(memo.name), memo);
          void queryClient.invalidateQueries({ queryKey: memoKeys.lists() });
          void queryClient.invalidateQueries({ queryKey: userKeys.stats() });
        },
        onDeleted: async (memoName) => {
          if (spell.current.offline) spell.current.synced++;
          await deleteReplicaMemos([memoName]);
          await forgetUnavailableMemo(queryClient, memoName);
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
  }, [user, queryClient]);
}
