import "fake-indexeddb/auto";
import { create } from "@bufbuild/protobuf";
import { IDBFactory } from "fake-indexeddb";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { closeOfflineDatabaseForTests } from "@/lib/offline/db";
import {
  enqueueMemoDelete,
  enqueueMemoUpdate,
  loadMutationOutbox,
  resetMutationOutboxForTests,
  setMutationOutboxUser,
} from "@/lib/offline/mutation-outbox";
import { enqueueMemo, loadOutbox, resetOutboxForTests, setOutboxUser } from "@/lib/offline/outbox";
import { reportReachable, reportUnreachable } from "@/lib/offline/reachability";
import {
  clearReplica,
  getReplicaMemo,
  getReplicaMemos,
  isReplicaReady,
  loadReplica,
  resetReplicaForTests,
  syncReplica,
} from "@/lib/offline/replica";
import { State } from "@/types/proto/api/common_pb";
import { CreateMemoRequestSchema, MemoSchema, Visibility } from "@/types/proto/api/memo_service_pb";

const { listMemosMock, listMemoChangesMock } = vi.hoisted(() => ({
  listMemosMock: vi.fn(),
  listMemoChangesMock: vi.fn(),
}));

vi.mock("@/connect", () => ({
  memoServiceClient: {
    listMemos: listMemosMock,
    listMemoChanges: listMemoChangesMock,
  },
}));

const makeMemo = (name: string, content: string, state: State = State.NORMAL) =>
  create(MemoSchema, {
    name,
    creator: "users/alice",
    content,
    state,
    visibility: Visibility.PRIVATE,
  });

describe("replica", () => {
  beforeEach(async () => {
    vi.stubGlobal("indexedDB", new IDBFactory());
    Object.defineProperty(window, "isSecureContext", { value: true, configurable: true });
    closeOfflineDatabaseForTests();
    resetReplicaForTests();
    resetOutboxForTests();
    resetMutationOutboxForTests();
    listMemosMock.mockReset();
    listMemoChangesMock.mockReset();
    reportReachable();
    await loadOutbox();
    await loadMutationOutbox();
    setOutboxUser("users/alice");
    setMutationOutboxUser("users/alice");
  });

  it("bootstraps active and archived memos then applies incremental ListMemoChanges deltas", async () => {
    const m1 = makeMemo("memos/1", "First memo", State.NORMAL);
    const m2 = makeMemo("memos/2", "Archived memo", State.ARCHIVED);

    // 1. Bootstrap: probe cursor = 10, list NORMAL + ARCHIVED, then delta from 10 returns empty.
    listMemoChangesMock
      .mockResolvedValueOnce({ nextSeq: 10n, memos: [], deletedMemoNames: [], hasMore: false, resetRequired: false })
      .mockResolvedValueOnce({ nextSeq: 10n, memos: [], deletedMemoNames: [], hasMore: false, resetRequired: false });
    listMemosMock.mockResolvedValueOnce({ memos: [m1], nextPageToken: "" }).mockResolvedValueOnce({ memos: [m2], nextPageToken: "" });

    await syncReplica("users/alice");
    expect(isReplicaReady("users/alice")).toBe(true);
    expect(
      getReplicaMemos()
        .map((m) => m.name)
        .sort(),
    ).toEqual(["memos/1", "memos/2"]);

    // 2. Incremental delta: m1 edited, m3 created, m2 deleted.
    const m1Edited = makeMemo("memos/1", "First memo edited", State.NORMAL);
    const m3 = makeMemo("memos/3", "Created on desktop", State.NORMAL);
    listMemoChangesMock.mockResolvedValueOnce({
      nextSeq: 15n,
      memos: [m1Edited, m3],
      deletedMemoNames: ["memos/2"],
      hasMore: false,
      resetRequired: false,
    });

    await syncReplica("users/alice");
    expect(
      getReplicaMemos()
        .map((m) => m.name)
        .sort(),
    ).toEqual(["memos/1", "memos/3"]);
    expect(getReplicaMemo("memos/1")?.content).toBe("First memo edited");
    expect(getReplicaMemo("memos/2")).toBeUndefined();

    // 3. Survives reload from IndexedDB while offline.
    reportUnreachable();
    resetReplicaForTests();
    await loadReplica("users/alice");
    expect(isReplicaReady("users/alice")).toBe(true);
    expect(getReplicaMemo("memos/3")?.content).toBe("Created on desktop");
  });

  it("overlays pending offline creates, edits, and deletes live on top of the replica", async () => {
    const m1 = makeMemo("memos/1", "Server original");
    const m2 = makeMemo("memos/2", "To delete offline");

    listMemoChangesMock
      .mockResolvedValueOnce({ nextSeq: 5n, memos: [], deletedMemoNames: [], hasMore: false, resetRequired: false })
      .mockResolvedValueOnce({ nextSeq: 5n, memos: [], deletedMemoNames: [], hasMore: false, resetRequired: false });
    listMemosMock.mockResolvedValueOnce({ memos: [m1, m2], nextPageToken: "" }).mockResolvedValueOnce({ memos: [], nextPageToken: "" });

    await syncReplica("users/alice");
    reportUnreachable();

    // Create a new memo offline
    const created = await enqueueMemo(
      create(CreateMemoRequestSchema, { memo: create(MemoSchema, { content: "Offline note #trip", visibility: Visibility.PRIVATE }) }),
      "users/alice",
    );
    // Edit m1 offline
    await enqueueMemoUpdate("users/alice", "memos/1", { name: "memos/1", content: "Locally edited" }, ["content"]);
    // Delete m2 offline
    await enqueueMemoDelete("users/alice", "memos/2");

    expect(getReplicaMemo("memos/1")?.content).toBe("Locally edited");
    expect(getReplicaMemo("memos/2")).toBeUndefined();
    expect(getReplicaMemo(created.name)?.content).toBe("Offline note #trip");

    await clearReplica();
    expect(isReplicaReady("users/alice")).toBe(false);
  });
});
