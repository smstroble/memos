import "fake-indexeddb/auto";
import { create } from "@bufbuild/protobuf";
import { Code, ConnectError } from "@connectrpc/connect";
import { IDBFactory } from "fake-indexeddb";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { closeOfflineDatabaseForTests } from "@/lib/offline/db";
import {
  applyPendingMutationToMemo,
  drainMutationOutbox,
  enqueueMemoDelete,
  enqueueMemoUpdate,
  getMutationOutboxRecords,
  isMutationOutboxAvailable,
  isPendingDelete,
  loadMutationOutbox,
  resetMutationOutboxForTests,
  setMutationOutboxUser,
  startMutationOutboxDrain,
} from "@/lib/offline/mutation-outbox";
import { reportReachable, reportUnreachable } from "@/lib/offline/reachability";
import { State } from "@/types/proto/api/common_pb";
import { MemoSchema, Visibility } from "@/types/proto/api/memo_service_pb";

const { updateMemoMock, deleteMemoMock } = vi.hoisted(() => ({
  updateMemoMock: vi.fn(),
  deleteMemoMock: vi.fn(),
}));

vi.mock("@/connect", () => ({
  memoServiceClient: {
    updateMemo: updateMemoMock,
    deleteMemo: deleteMemoMock,
  },
}));

const makeMemo = (name: string, content: string) =>
  create(MemoSchema, {
    name,
    creator: "users/alice",
    content,
    state: State.NORMAL,
    visibility: Visibility.PRIVATE,
    pinned: false,
  });

describe("mutation-outbox", () => {
  beforeEach(async () => {
    vi.stubGlobal("indexedDB", new IDBFactory());
    closeOfflineDatabaseForTests();
    resetMutationOutboxForTests();
    updateMemoMock.mockReset();
    deleteMemoMock.mockReset();
    reportUnreachable();
    await loadMutationOutbox();
    setMutationOutboxUser("users/alice");
  });

  it("coalesces multiple offline updates to the same memo and overlays them locally", async () => {
    expect(isMutationOutboxAvailable()).toBe(true);

    const r1 = await enqueueMemoUpdate("users/alice", "memos/1", { name: "memos/1", content: "Edited #work" }, ["content"]);
    const r2 = await enqueueMemoUpdate("users/alice", "memos/1", { name: "memos/1", pinned: true }, ["pinned"]);

    expect(getMutationOutboxRecords()).toHaveLength(1);
    expect(r2.idempotencyKey).not.toBe(r1.idempotencyKey);
    expect(r2.updateMask).toEqual(["content", "pinned"]);

    const projected = applyPendingMutationToMemo(makeMemo("memos/1", "Original"));
    expect(projected?.content).toBe("Edited #work");
    expect(projected?.pinned).toBe(true);
    expect(projected?.tags).toEqual(["work"]);
  });

  it("collapses pending updates into a delete and hides deleted memos", async () => {
    await enqueueMemoUpdate("users/alice", "memos/1", { name: "memos/1", content: "Temp edit" }, ["content"]);
    await enqueueMemoDelete("users/alice", "memos/1");

    expect(getMutationOutboxRecords()).toHaveLength(1);
    expect(getMutationOutboxRecords()[0].kind).toBe("delete");
    expect(isPendingDelete("memos/1")).toBe(true);
    expect(applyPendingMutationToMemo(makeMemo("memos/1", "Original"))).toBeNull();
  });

  it("drains queued updates and deletes with Idempotency-Key and clientWriteTime when online", async () => {
    const onUpdated = vi.fn();
    const onDeleted = vi.fn();
    const stop = startMutationOutboxDrain({ onUpdated, onDeleted });

    const editRecord = await enqueueMemoUpdate("users/alice", "memos/1", { name: "memos/1", content: "Synced" }, ["content"]);
    const deleteRecord = await enqueueMemoDelete("users/alice", "memos/2");

    const serverMemo = makeMemo("memos/1", "Synced");
    updateMemoMock.mockResolvedValueOnce(serverMemo);
    deleteMemoMock.mockResolvedValueOnce({});

    reportReachable();
    await drainMutationOutbox();
    stop();

    expect(updateMemoMock).toHaveBeenCalledTimes(1);
    const [updateReq, updateOpts] = updateMemoMock.mock.calls[0];
    expect(updateReq.memo.name).toBe("memos/1");
    expect(updateReq.memo.content).toBe("Synced");
    expect(updateReq.clientWriteTime).toBeDefined();
    expect(updateOpts.headers["Idempotency-Key"]).toBe(editRecord.idempotencyKey);

    expect(deleteMemoMock).toHaveBeenCalledTimes(1);
    const [deleteReq, deleteOpts] = deleteMemoMock.mock.calls[0];
    expect(deleteReq.name).toBe("memos/2");
    expect(deleteReq.allowMissing).toBe(true);
    expect(deleteReq.clientWriteTime).toBeDefined();
    expect(deleteOpts.headers["Idempotency-Key"]).toBe(deleteRecord.idempotencyKey);

    expect(onUpdated).toHaveBeenCalledWith(serverMemo);
    expect(onDeleted).toHaveBeenCalledWith("memos/2");
    expect(getMutationOutboxRecords()).toHaveLength(0);
  });

  it("drops obsolete offline update when server returns NotFound", async () => {
    const onDeleted = vi.fn();
    const stop = startMutationOutboxDrain({ onUpdated: vi.fn(), onDeleted });

    await enqueueMemoUpdate("users/alice", "memos/gone", { name: "memos/gone", content: "Stale" }, ["content"]);
    updateMemoMock.mockRejectedValueOnce(new ConnectError("not found", Code.NotFound));

    reportReachable();
    await drainMutationOutbox();
    stop();

    expect(onDeleted).toHaveBeenCalledWith("memos/gone");
    expect(getMutationOutboxRecords()).toHaveLength(0);
  });
});
