import { useCallback, useSyncExternalStore } from "react";
import { canEvaluateCELFilter, isPersonalQueryFilter } from "@/lib/offline/local-query";
import { getMutationOutboxRecords, type MutationOutboxRecord, subscribeMutationOutbox } from "@/lib/offline/mutation-outbox";
import { getOutboxUser, subscribeOutbox } from "@/lib/offline/outbox";
import { getBaseReplicaMemo, getReplicaMemo, getReplicaSnapshot, type ReplicaSnapshot, subscribeReplica } from "@/lib/offline/replica";
import type { State } from "@/types/proto/api/common_pb";
import type { Memo } from "@/types/proto/api/memo_service_pb";

/** The active user name bound to the local outboxes. */
export function useOutboxUser(): string | undefined {
  return useSyncExternalStore(subscribeOutbox, getOutboxUser, getOutboxUser);
}

/** The current user's unsent edits and deletes on existing memos, oldest first. */
export function useMutationOutboxRecords(): MutationOutboxRecord[] {
  return useSyncExternalStore(subscribeMutationOutbox, getMutationOutboxRecords, getMutationOutboxRecords);
}

/** Subscribes a React hook to an immutable snapshot of the local memo replica, readiness, and sync timestamp. */
export function useReplicaSnapshot(): ReplicaSnapshot {
  return useSyncExternalStore(subscribeReplica, getReplicaSnapshot, getReplicaSnapshot);
}

/** Subscribes a React component to one memo from the local replica (falling back to its base copy). */
export function useReplicaMemo(name: string): Memo | undefined {
  const getSnapshot = useCallback(() => getReplicaMemo(name) ?? getBaseReplicaMemo(name), [name]);
  return useSyncExternalStore(subscribeReplica, getSnapshot, getSnapshot);
}

/** Returns true when a query scoped to `user` + `filter` + `state` can be served completely from the local replica snapshot. */
export function canServePersonalReplica(
  replica: ReplicaSnapshot,
  user: string | undefined,
  filter: string | undefined,
  state: State,
  enabled = true,
): user is string {
  return Boolean(
    enabled && user && replica.ready && replica.user === user && isPersonalQueryFilter(filter, user, state) && canEvaluateCELFilter(filter),
  );
}

/**
 * Shapes a standard TanStack Query result when served from the local replica so
 * consumers inspecting `status`, `isSuccess`, `isLoading`, or `isError` all see
 * a consistent successful state.
 */
export function withLocalQueryData<TQuery extends { dataUpdatedAt: number }, TData>(query: TQuery, data: TData, lastSyncedAt: number) {
  return {
    ...query,
    data,
    status: "success" as const,
    isSuccess: true as const,
    isLoading: false as const,
    isPending: false as const,
    isError: false as const,
    isLoadingError: false as const,
    isRefetchError: false as const,
    isPaused: false as const,
    error: null,
    dataUpdatedAt: lastSyncedAt || query.dataUpdatedAt,
  };
}

/** Shapes an infinite TanStack Query result when served from the local replica. */
export function withLocalInfiniteQueryData<TQuery extends { dataUpdatedAt: number }, TData>(
  query: TQuery,
  data: TData,
  lastSyncedAt: number,
) {
  return {
    ...withLocalQueryData(query, data, lastSyncedAt),
    hasNextPage: false as const,
  };
}
