import { create } from "@bufbuild/protobuf";
import { useQuery } from "@tanstack/react-query";
import { useMemo, useSyncExternalStore } from "react";
import { memoServiceClient } from "@/connect";
import { useMemoBlurs } from "@/contexts/MemoBlurContext";
import { useView } from "@/contexts/ViewContext";
import { memoKeys } from "@/hooks/useMemoQueries";
import { useReachability } from "@/hooks/useReachability";
import { getLocalMonthTimestampRange, withTimestampRange } from "@/lib/calendar-utils";
import { canEvaluateCELFilter, isPersonalQueryFilter, queryLocalMemos } from "@/lib/offline/local-query";
import { applyPendingMutationToMemo } from "@/lib/offline/mutation-outbox";
import { getOutboxUser } from "@/lib/offline/outbox";
import { getReplicaMemos, isReplicaReady, subscribeReplica } from "@/lib/offline/replica";
import { State } from "@/types/proto/api/common_pb";
import { ListMemosRequestSchema, type Memo } from "@/types/proto/api/memo_service_pb";
import { buildCalendarMonthModel } from "./dayModel";

/** A month usually fits one page; the loop below still drains any that do not. */
const MONTH_PAGE_SIZE = 500;
const NO_MEMOS: Memo[] = [];

export interface UseMonthMemosOptions {
  /** `YYYY-MM` */
  month: string;
  /** CEL clauses fixing whose memos and which collection; the month range is added here. */
  filter?: string;
  enabled?: boolean;
}

/** Every page of the month: a partial month would understate counts and drop rows. */
const listWholeMonth = async (filter: string | undefined, orderBy: string): Promise<Memo[]> => {
  const memos: Memo[] = [];
  let pageToken = "";
  do {
    const response = await memoServiceClient.listMemos(
      create(ListMemosRequestSchema, { state: State.NORMAL, filter, orderBy, pageSize: MONTH_PAGE_SIZE, pageToken }),
    );
    memos.push(...response.memos);
    pageToken = response.nextPageToken;
  } while (pageToken);
  return memos;
};

/**
 * Every memo of one month, folded into per-day summaries for the grid. Lives under the memo
 * list cache key so the create/update/delete mutations invalidate it like any other list.
 */
export const useMonthMemos = ({ month, filter, enabled = true }: UseMonthMemosOptions) => {
  const { timeBasis } = useView();
  const monthFilter = withTimestampRange(filter, getLocalMonthTimestampRange(month), timeBasis);
  const orderBy = `${timeBasis} asc`;
  const replicaMemos = useSyncExternalStore(subscribeReplica, getReplicaMemos, getReplicaMemos);
  const unreachable = useReachability() === "unreachable";

  const query = useQuery({
    queryKey: [...memoKeys.lists(), "calendar-month", { filter: monthFilter, orderBy }],
    queryFn: () => listWholeMonth(monthFilter, orderBy),
    enabled,
    staleTime: 1000 * 60,
  });

  const user = getOutboxUser();
  const canServeLocal =
    enabled &&
    Boolean(user && isReplicaReady(user) && isPersonalQueryFilter(monthFilter, user, State.NORMAL) && canEvaluateCELFilter(monthFilter));
  const useLocal = canServeLocal && (unreachable || query.data === undefined);

  const memos = useMemo(() => {
    if (useLocal) {
      return queryLocalMemos(replicaMemos, { state: State.NORMAL, filter: monthFilter, orderBy });
    }
    if (!query.data) return NO_MEMOS;
    return query.data.map(applyPendingMutationToMemo).filter((m): m is Memo => m !== null);
  }, [useLocal, replicaMemos, monthFilter, orderBy, query.data]);

  const blurs = useMemoBlurs(memos);
  const model = useMemo(
    () => buildCalendarMonthModel(memos, timeBasis, { isRedacted: (memo) => Boolean(blurs.get(memo.name)?.hidden) }),
    [memos, timeBasis, blurs],
  );
  return {
    model,
    isLoading: useLocal ? false : query.isPending,
    error: useLocal ? undefined : query.isError ? query.error : undefined,
    refetch: query.refetch,
  };
};
