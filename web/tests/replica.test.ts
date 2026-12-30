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
import { resetReadingCopyForTests, setReadingCopyUser } from "@/lib/offline/reading-copy";
import {
  clearReplica,
  getReplicaMemo,
  getReplicaMemos,
  isReplicaReady,
  loadReplica,
  resetReplicaForTests,
  syncReplica,
  upsertReplicaMemos,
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
    resetReadingCopyForTests();
    resetReplicaForTests();
    resetOutboxForTests();
    resetMutationOutboxForTests();
    listMemosMock.mockReset();
    listMemoChangesMock.mockReset();
    reportReachable();
    await loadOutbox();
    await loadMutationOutbox();
    setReadingCopyUser("users/alice");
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

  it("clears in-memory replica when clearReadingCopy runs and coalesces concurrent syncReplica calls", async () => {
    const { clearReadingCopy } = await import("@/lib/offline/reading-copy");
    const m1 = makeMemo("memos/1", "First");
    const m2 = makeMemo("memos/2", "Second");

    listMemoChangesMock
      .mockResolvedValueOnce({ nextSeq: 1n, memos: [], deletedMemoNames: [], hasMore: false, resetRequired: false })
      .mockResolvedValueOnce({ nextSeq: 1n, memos: [], deletedMemoNames: [], hasMore: false, resetRequired: false });
    listMemosMock.mockResolvedValueOnce({ memos: [m1], nextPageToken: "" }).mockResolvedValueOnce({ memos: [], nextPageToken: "" });

    await syncReplica("users/alice");
    expect(isReplicaReady("users/alice")).toBe(true);

    // clearReadingCopy must immediately reset in-memory replica too.
    await clearReadingCopy();
    expect(isReplicaReady("users/alice")).toBe(false);
    expect(getReplicaMemos()).toHaveLength(0);

    // Concurrent syncReplica calls coalesce so a second trigger runs after the first completes.
    let resolveFirst: ((val: unknown) => void) | undefined;
    listMemoChangesMock
      .mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            resolveFirst = resolve;
          }),
      )
      .mockResolvedValueOnce({ nextSeq: 2n, memos: [], deletedMemoNames: [], hasMore: false, resetRequired: false })
      .mockResolvedValueOnce({ nextSeq: 3n, memos: [m2], deletedMemoNames: [], hasMore: false, resetRequired: false });
    listMemosMock.mockResolvedValueOnce({ memos: [m1], nextPageToken: "" }).mockResolvedValueOnce({ memos: [], nextPageToken: "" });

    const firstSync = syncReplica("users/alice");
    const secondSync = syncReplica("users/alice");
    await vi.waitFor(() => expect(resolveFirst).toBeDefined());
    resolveFirst?.({ nextSeq: 2n, memos: [], deletedMemoNames: [], hasMore: false, resetRequired: false });
    await Promise.all([firstSync, secondSync]);

    expect(getReplicaMemo("memos/1")?.content).toBe("First");
    expect(getReplicaMemo("memos/2")?.content).toBe("Second");
  });

  it("blocks replica writes during read-only snapshot boot and preserves lastSeq if delta transaction fails", async () => {
    const m1 = makeMemo("memos/1", "Seeded");
    listMemoChangesMock
      .mockResolvedValueOnce({ nextSeq: 10n, memos: [], deletedMemoNames: [], hasMore: false, resetRequired: false })
      .mockResolvedValueOnce({ nextSeq: 10n, memos: [], deletedMemoNames: [], hasMore: false, resetRequired: false });
    listMemosMock.mockResolvedValueOnce({ memos: [m1], nextPageToken: "" }).mockResolvedValueOnce({ memos: [], nextPageToken: "" });

    await syncReplica("users/alice");
    expect(getReplicaMemo("memos/1")?.content).toBe("Seeded");

    // During read-only cold boot, reads work but upsertReplicaMemos and syncReplica must not write.
    setReadingCopyUser("users/alice", { readOnly: true });
    await upsertReplicaMemos("users/alice", [makeMemo("memos/blocked", "Should not persist")]);
    expect(getReplicaMemo("memos/blocked")).toBeUndefined();

    // Restore verified write mode and simulate an IndexedDB failure during delta apply.
    setReadingCopyUser("users/alice", { readOnly: false });
    const dbMod = await import("@/lib/offline/db");
    const txSpy = vi.spyOn(dbMod, "withTransaction").mockRejectedValueOnce(new DOMException("Quota exceeded", "QuotaExceededError"));
    listMemoChangesMock.mockResolvedValueOnce({
      nextSeq: 20n,
      memos: [makeMemo("memos/2", "Missed on quota error")],
      deletedMemoNames: [],
      hasMore: false,
      resetRequired: false,
    });

    await syncReplica("users/alice");
    txSpy.mockRestore();

    // Memo was not applied in memory and lastSeq must still be 10 so the next sync retries from 10.
    expect(getReplicaMemo("memos/2")).toBeUndefined();
    listMemoChangesMock.mockResolvedValueOnce({
      nextSeq: 20n,
      memos: [makeMemo("memos/2", "Applied on retry")],
      deletedMemoNames: [],
      hasMore: false,
      resetRequired: false,
    });
    await syncReplica("users/alice");
    expect(listMemoChangesMock).toHaveBeenLastCalledWith(
      { sinceSeq: 10n, pageSize: 200 },
      expect.objectContaining({ signal: expect.any(AbortSignal) }),
    );
    expect(getReplicaMemo("memos/2")?.content).toBe("Applied on retry");
  });

  it("does not report replica ready from partial upserts before bootstrap completes", async () => {
    await loadReplica("users/alice");
    await upsertReplicaMemos("users/alice", [makeMemo("memos/partial", "Single memo")]);
    expect(isReplicaReady("users/alice")).toBe(false);
    expect(getReplicaMemo("memos/partial")?.content).toBe("Single memo");
  });

  it("does not block local replica upserts behind a stalled syncReplica RPC and aborts sync on account switch", async () => {
    await loadReplica("users/alice");
    let capturedSignal: AbortSignal | undefined;
    listMemoChangesMock.mockImplementationOnce(
      (_req: unknown, opts?: { signal?: AbortSignal }) =>
        new Promise((_resolve, reject) => {
          capturedSignal = opts?.signal;
          opts?.signal?.addEventListener("abort", () => reject(new DOMException("Aborted", "AbortError")), { once: true });
        }),
    );

    const stalledSync = syncReplica("users/alice");
    await vi.waitFor(() => expect(capturedSignal).toBeDefined());

    // Local upsert must complete immediately without waiting for the stalled network RPC.
    await upsertReplicaMemos("users/alice", [makeMemo("memos/fast", "Local write while syncing")]);
    expect(getReplicaMemo("memos/fast")?.content).toBe("Local write while syncing");

    // Switching accounts must abort the stalled sync RPC immediately and settle stalledSync.
    await loadReplica("users/bob");
    expect(capturedSignal?.aborted).toBe(true);
    expect(await stalledSync).toBe(false);
  });
});
