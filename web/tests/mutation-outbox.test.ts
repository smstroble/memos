import "fake-indexeddb/auto";
import { create } from "@bufbuild/protobuf";
import { Code, ConnectError } from "@connectrpc/connect";
import { IDBFactory } from "fake-indexeddb";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { closeOfflineDatabaseForTests } from "@/lib/offline/db";
import { writeDraft } from "@/lib/offline/drafts";
import {
  applyPendingMutationToMemo,
  discardMutationOutboxForUser,
  discardMutationRecord,
  enqueueMemoDelete,
  enqueueMemoUpdate,
  getMutationOutboxRecords,
  isMutationOutboxAvailable,
  isPendingDelete,
  loadMutationOutbox,
  reconcileMutationAfterOnlineUpdate,
  resetMutationOutboxForTests,
  retryMutationRecord,
  setMutationOutboxUser,
} from "@/lib/offline/mutation-outbox";
import {
  drainMutationOutbox,
  requestMutationOutboxDrain,
  resetMutationOutboxDrainForTests,
  startMutationOutboxDrain,
} from "@/lib/offline/mutation-outbox-drain";
import { readOutboxFile } from "@/lib/offline/outbox";
import { reportReachable, reportUnreachable } from "@/lib/offline/reachability";
import { AttachmentSchema, UploadAttachmentSpecSchema } from "@/types/proto/api/attachment_service_pb";
import { State } from "@/types/proto/api/common_pb";
import { MemoSchema, Visibility } from "@/types/proto/api/memo_service_pb";

const { getMemoMock, updateMemoMock, deleteMemoMock, uploadWithSpecMock } = vi.hoisted(() => ({
  getMemoMock: vi.fn(),
  updateMemoMock: vi.fn(),
  deleteMemoMock: vi.fn(),
  uploadWithSpecMock: vi.fn(),
}));

vi.mock("@/connect", () => ({
  memoServiceClient: {
    getMemo: getMemoMock,
    updateMemo: updateMemoMock,
    deleteMemo: deleteMemoMock,
  },
}));

vi.mock("@/lib/attachment-upload", () => ({
  uploadWithSpec: uploadWithSpecMock,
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
    resetMutationOutboxDrainForTests();
    resetMutationOutboxForTests();
    getMemoMock.mockReset();
    updateMemoMock.mockReset();
    deleteMemoMock.mockReset();
    uploadWithSpecMock.mockReset();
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

  it("drops obsolete offline update when server confirms the target memo is NotFound", async () => {
    const onDeleted = vi.fn();
    const stop = startMutationOutboxDrain({ onUpdated: vi.fn(), onDeleted });

    await enqueueMemoUpdate("users/alice", "memos/gone", { name: "memos/gone", content: "Stale" }, ["content"]);
    updateMemoMock.mockRejectedValueOnce(new ConnectError("not found", Code.NotFound));
    getMemoMock.mockRejectedValueOnce(new ConnectError("not found", Code.NotFound));

    reportReachable();
    await drainMutationOutbox();
    stop();

    expect(getMemoMock).toHaveBeenCalledWith({ name: "memos/gone" });
    expect(onDeleted).toHaveBeenCalledWith("memos/gone");
    expect(getMutationOutboxRecords()).toHaveLength(0);
  });

  it("rejects without deleting when updateMemo returns NotFound for a missing attachment/relation on an existing memo", async () => {
    const onDeleted = vi.fn();
    const stop = startMutationOutboxDrain({ onUpdated: vi.fn(), onDeleted });

    await enqueueMemoUpdate("users/alice", "memos/alive", { name: "memos/alive", content: "Important offline edit" }, ["content"]);
    updateMemoMock.mockRejectedValueOnce(new ConnectError("attachment not found", Code.NotFound));
    getMemoMock.mockResolvedValueOnce(makeMemo("memos/alive", "Server version"));

    reportReachable();
    await drainMutationOutbox();
    stop();

    expect(getMemoMock).toHaveBeenCalledWith({ name: "memos/alive" });
    expect(onDeleted).not.toHaveBeenCalled();
    expect(getMutationOutboxRecords()).toHaveLength(1);
    expect(getMutationOutboxRecords()[0].state).toBe("rejected");
  });

  it("retains pending attachment bytes in OUTBOX_FILES_STORE when an edit draft is discarded", async () => {
    const fileId = "att-mut-keep-1";
    const file = new File(["offline-edit-photo"], "photo.png", { type: "image/png" });
    await writeDraft("users/alice-edit:memos/1", "draft", new Map([[fileId, file]]));

    const spec = create(UploadAttachmentSpecSchema, {
      attachmentId: fileId,
      totalSize: BigInt(file.size),
      attachment: create(AttachmentSchema, { filename: "photo.png", type: "image/png" }),
    });
    await enqueueMemoUpdate(
      "users/alice",
      "memos/1",
      {
        name: "memos/1",
        content: "with photo",
        attachments: [create(AttachmentSchema, { name: `attachments/${fileId}`, filename: "photo.png", type: "image/png" })],
      },
      ["content", "attachments"],
      [{ id: fileId, blob: file, spec }],
    );

    // Discarding the draft must NOT delete attachment bytes still owned by mutation-outbox.
    await writeDraft("users/alice-edit:memos/1", undefined, new Map());
    const stored = await readOutboxFile(fileId);
    expect(stored).toBeDefined();
    expect(stored?.size).toBe(file.size);
  });

  it("reconciles pending update records after a direct online update commits overlapping fields", async () => {
    await enqueueMemoUpdate(
      "users/alice",
      "memos/space-move",
      { name: "memos/space-move", content: "Offline draft", visibility: Visibility.PUBLIC },
      ["content", "visibility"],
    );

    // Partial online Space move strips committed visibility while keeping uncommitted content
    // and advances clientWriteTime past the online Space move so LWW does not drop it.
    const onlineMoveTs = Date.now() + 60_000;
    await reconcileMutationAfterOnlineUpdate("memos/space-move", ["space", "visibility"], onlineMoveTs);
    expect(getMutationOutboxRecords()).toHaveLength(1);
    expect(getMutationOutboxRecords()[0].updateMask).toEqual(["content"]);
    expect(getMutationOutboxRecords()[0].clientWriteTime).toBeGreaterThanOrEqual(onlineMoveTs);

    // Full online save removes the superseded mutation record completely.
    await reconcileMutationAfterOnlineUpdate("memos/space-move", ["content", "space"]);
    expect(getMutationOutboxRecords()).toHaveLength(0);
  });

  it("isolates cross-user mutations and keeps rejected deletes visible until retried or discarded", async () => {
    // User A queues an edit; user B writing the same memo name must never inherit user A's patch.
    await enqueueMemoUpdate("users/alice", "memos/shared", { name: "memos/shared", content: "Alice secret" }, ["content"]);
    setMutationOutboxUser("users/bob");
    const bobRecord = await enqueueMemoUpdate("users/bob", "memos/shared", { name: "memos/shared", pinned: true }, ["pinned"]);
    expect(bobRecord.updateMask).toEqual(["pinned"]);

    // discardMutationOutboxForUser reads fresh from IndexedDB even after memory reset.
    resetMutationOutboxForTests();
    await discardMutationOutboxForUser("users/bob");
    await loadMutationOutbox();
    setMutationOutboxUser("users/bob");
    expect(getMutationOutboxRecords()).toHaveLength(0);

    // Rejected delete must NOT keep hiding the memo forever; retry/discard work cleanly.
    setMutationOutboxUser("users/alice");
    const stop = startMutationOutboxDrain({ onUpdated: vi.fn(), onDeleted: vi.fn() });
    await enqueueMemoDelete("users/alice", "memos/locked");
    deleteMemoMock.mockRejectedValueOnce(new ConnectError("permission denied", Code.PermissionDenied));
    reportReachable();
    await drainMutationOutbox();
    stop();

    expect(getMutationOutboxRecords()[0]?.state).toBe("rejected");
    expect(isPendingDelete("memos/locked")).toBe(false);
    expect(applyPendingMutationToMemo(makeMemo("memos/locked", "Still visible"))?.content).toBe("Still visible");

    await retryMutationRecord("memos/locked");
    expect(getMutationOutboxRecords()[0]?.state).toBe("queued");

    await discardMutationRecord("memos/locked");
    expect(getMutationOutboxRecords()).toHaveLength(0);
  });

  it("recomputes memo.property flags on offline content edits and guards in-flight drains across account switch", async () => {
    await enqueueMemoUpdate("users/alice", "memos/prop", { name: "memos/prop", content: "- [ ] Task with `code` https://example.com" }, [
      "content",
    ]);
    const projected = applyPendingMutationToMemo(makeMemo("memos/prop", "Plain"));
    expect(projected?.property?.hasTaskList).toBe(true);
    expect(projected?.property?.hasIncompleteTasks).toBe(true);
    expect(projected?.property?.hasCode).toBe(true);
    expect(projected?.property?.hasLink).toBe(true);

    // Stopping drain / switching user mid-flight must not invoke old handlers or send next record.
    await enqueueMemoUpdate("users/alice", "memos/second", { name: "memos/second", content: "Should not run" }, ["content"]);
    const onUpdated = vi.fn();
    let resolveFirst: ((m: ReturnType<typeof makeMemo>) => void) | undefined;
    updateMemoMock.mockImplementationOnce(
      () =>
        new Promise((resolve) => {
          resolveFirst = resolve;
        }),
    );

    const stop = startMutationOutboxDrain({ onUpdated, onDeleted: vi.fn() });
    reportReachable();
    const drainPromise = drainMutationOutbox();
    await vi.waitFor(() => expect(resolveFirst).toBeDefined());

    // Switch user and stop drain while the first RPC is in flight.
    stop();
    setMutationOutboxUser("users/bob");
    resolveFirst?.(makeMemo("memos/prop", "- [ ] Task with `code` https://example.com"));
    await drainPromise;

    expect(onUpdated).not.toHaveBeenCalled();
    expect(updateMemoMock).toHaveBeenCalledTimes(1);
  });

  it("re-checks record after attachment upload, scopes NotFound to updateMemo, and honors rerunRequested wakeups", async () => {
    // 1. Discarding a queued edit while its attachment is uploading must skip updateMemo.
    let resolveUpload: (() => void) | undefined;
    uploadWithSpecMock.mockImplementationOnce(
      () =>
        new Promise<void>((resolve) => {
          resolveUpload = resolve;
        }),
    );
    const file = new Blob(["img"], { type: "image/png" });
    const spec = create(UploadAttachmentSpecSchema, {
      attachment: create(AttachmentSchema, { filename: "pic.png", type: "image/png" }),
      totalSize: BigInt(file.size),
      attachmentId: "att-discard-race",
    });
    await enqueueMemoUpdate(
      "users/alice",
      "memos/race-discard",
      {
        name: "memos/race-discard",
        content: "Will be discarded mid-upload",
        attachments: [create(AttachmentSchema, { name: "attachments/att-discard-race", filename: "pic.png", type: "image/png" })],
      },
      ["content", "attachments"],
      [{ id: "att-discard-race", blob: file, spec }],
    );

    const onUpdated = vi.fn();
    const onDeleted = vi.fn();
    const stop = startMutationOutboxDrain({ onUpdated, onDeleted });
    reportReachable();
    const drain1 = drainMutationOutbox();
    await vi.waitFor(() => expect(resolveUpload).toBeDefined());
    await discardMutationRecord("memos/race-discard");
    resolveUpload?.();
    await drain1;

    expect(updateMemoMock).not.toHaveBeenCalled();
    expect(onUpdated).not.toHaveBeenCalled();

    // 2. NotFound from uploadWithSpec must reject the mutation rather than calling onDeleted.
    uploadWithSpecMock.mockRejectedValueOnce(new ConnectError("upload endpoint missing", Code.NotFound));
    await enqueueMemoUpdate(
      "users/alice",
      "memos/upload-404",
      {
        name: "memos/upload-404",
        content: "Upload 404",
        attachments: [create(AttachmentSchema, { name: "attachments/att-404", filename: "doc.pdf", type: "application/pdf" })],
      },
      ["content", "attachments"],
      [
        {
          id: "att-404",
          blob: new Blob(["pdf"], { type: "application/pdf" }),
          spec: create(UploadAttachmentSpecSchema, {
            attachment: create(AttachmentSchema, { filename: "doc.pdf", type: "application/pdf" }),
            totalSize: 3n,
            attachmentId: "att-404",
          }),
        },
      ],
    );
    await drainMutationOutbox();
    expect(onDeleted).not.toHaveBeenCalled();
    expect(getMutationOutboxRecords().find((r) => r.memoName === "memos/upload-404")?.state).toBe("rejected");
    await discardMutationRecord("memos/upload-404");

    // 3. A drain wakeup arriving while draining must rerun and flush a newly queued record.
    let resolveFirstUpdate: ((m: ReturnType<typeof makeMemo>) => void) | undefined;
    updateMemoMock
      .mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            resolveFirstUpdate = resolve;
          }),
      )
      .mockResolvedValueOnce(makeMemo("memos/rerun-2", "Second flushed"));
    await enqueueMemoUpdate("users/alice", "memos/rerun-1", { name: "memos/rerun-1", content: "First" }, ["content"]);
    const drain2 = drainMutationOutbox();
    await vi.waitFor(() => expect(resolveFirstUpdate).toBeDefined());
    await enqueueMemoUpdate("users/alice", "memos/rerun-2", { name: "memos/rerun-2", content: "Second" }, ["content"]);
    requestMutationOutboxDrain(0);
    resolveFirstUpdate?.(makeMemo("memos/rerun-1", "First"));
    await drain2;
    await vi.waitFor(() => expect(getMutationOutboxRecords()).toHaveLength(0));
    stop();
  });
});
