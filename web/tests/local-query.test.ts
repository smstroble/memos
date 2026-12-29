import { create, type MessageInitShape } from "@bufbuild/protobuf";
import { timestampFromDate } from "@bufbuild/protobuf/wkt";
import { describe, expect, it } from "vitest";
import {
  canEvaluateCELFilter,
  computeLocalUserStats,
  isPersonalQueryFilter,
  matchesCELFilter,
  queryLocalMemos,
} from "@/lib/offline/local-query";
import { AttachmentSchema } from "@/types/proto/api/attachment_service_pb";
import { State } from "@/types/proto/api/common_pb";
import { LocationSchema, Memo_PropertySchema, MemoSchema, Visibility } from "@/types/proto/api/memo_service_pb";

const makeMemo = (name: string, content: string, overrides: MessageInitShape<typeof MemoSchema> = {}) =>
  create(MemoSchema, {
    name,
    creator: "users/alice",
    content,
    state: State.NORMAL,
    visibility: Visibility.PRIVATE,
    createTime: timestampFromDate(new Date("2026-06-15T10:00:00Z")),
    updateTime: timestampFromDate(new Date("2026-06-15T12:00:00Z")),
    ...overrides,
  });

describe("local-query CEL engine", () => {
  it("evaluates content.contains case-insensitively and strips markdown escapes", () => {
    const memo = makeMemo("memos/1", "Working on foo\\_bar\\_baz #dev");
    expect(matchesCELFilter(memo, 'content.contains("FOO_BAR")')).toBe(true);
    expect(matchesCELFilter(memo, 'content.contains("working")')).toBe(true);
    expect(matchesCELFilter(memo, 'content.contains("missing")')).toBe(false);
  });

  it("evaluates tag in [...], tags.exists, tags.all, and size(tags)", () => {
    const memo = makeMemo("memos/1", "Notes #work/q4 #urgent", { tags: ["work/q4", "urgent"] });
    expect(matchesCELFilter(memo, 'tag in ["work/q4"]')).toBe(true);
    expect(matchesCELFilter(memo, 'tag in ["work"]')).toBe(false);
    expect(matchesCELFilter(memo, 'tags.exists(t, t.startsWith("work/"))')).toBe(true);
    expect(matchesCELFilter(memo, "tags.all(t, size(t) > 2)")).toBe(true);
    expect(matchesCELFilter(memo, "size(tags) == 2")).toBe(true);
  });

  it("evaluates timestamps, boolean properties, visibility, space, and parent", () => {
    const ts = Math.floor(new Date("2026-06-15T10:00:00Z").getTime() / 1000);
    const memo = makeMemo("memos/1", "- [ ] Buy milk\nhttps://example.com\n`code`", {
      pinned: true,
      visibility: Visibility.PUBLIC,
      space: "spaces/team",
      location: create(LocationSchema, { placeholder: "NYC" }),
      attachments: [create(AttachmentSchema, { name: "attachments/1", type: "image/png" })],
      property: create(Memo_PropertySchema, {
        hasLink: true,
        hasTaskList: true,
        hasIncompleteTasks: true,
        hasCode: true,
      }),
    });

    expect(
      matchesCELFilter(
        memo,
        `created_ts >= timestamp(${ts - 60}) && created_ts < timestamp(${ts + 60}) && pinned && visibility in ["PUBLIC", "PROTECTED"] && space == "spaces/team" && parent == null`,
      ),
    ).toBe(true);
    expect(
      matchesCELFilter(
        memo,
        "has_task_list && has_incomplete_tasks && has_link && has_code && has_location && has_attachments && has_image",
      ),
    ).toBe(true);
    expect(matchesCELFilter(memo, '!pinned || visibility == "PRIVATE"')).toBe(false);
  });

  it("distinguishes personal query filters from shared Space or Explore filters", () => {
    expect(isPersonalQueryFilter('(creator == "users/alice") && (parent == null)', "users/alice")).toBe(true);
    expect(isPersonalQueryFilter('(space == "spaces/team") && (creator == "users/alice")', "users/alice")).toBe(true);
    expect(isPersonalQueryFilter('creator == "users/bob"', "users/alice")).toBe(false);
    expect(isPersonalQueryFilter('space == "spaces/team"', "users/alice")).toBe(false);
    expect(isPersonalQueryFilter(undefined, "users/alice", State.NORMAL)).toBe(false);
    expect(isPersonalQueryFilter(undefined, "users/alice", State.ARCHIVED)).toBe(true);
    expect(canEvaluateCELFilter('content.contains("hello") && !pinned')).toBe(true);
    expect(canEvaluateCELFilter('content.contains("unterminated')).toBe(false);
  });

  it("sorts pinned memos first and respects create_time / update_time asc/desc", () => {
    const m1 = makeMemo("memos/1", "Old", {
      createTime: timestampFromDate(new Date("2026-01-01T00:00:00Z")),
      pinned: false,
    });
    const m2 = makeMemo("memos/2", "Pinned old", {
      createTime: timestampFromDate(new Date("2025-01-01T00:00:00Z")),
      pinned: true,
    });
    const m3 = makeMemo("memos/3", "Newest", {
      createTime: timestampFromDate(new Date("2026-06-01T00:00:00Z")),
      pinned: false,
    });
    const archived = makeMemo("memos/4", "Archived", { state: State.ARCHIVED });

    const pinnedDesc = queryLocalMemos([m1, m2, m3, archived], {
      state: State.NORMAL,
      orderBy: "pinned desc, create_time desc",
    });
    expect(pinnedDesc.map((m) => m.name)).toEqual(["memos/2", "memos/3", "memos/1"]);

    const asc = queryLocalMemos([m1, m2, m3], {
      state: State.NORMAL,
      orderBy: "create_time asc",
    });
    expect(asc.map((m) => m.name)).toEqual(["memos/2", "memos/1", "memos/3"]);
  });

  it("computes UserStats tagCounts, timestamps, pinnedMemos, and property stats", () => {
    const m1 = makeMemo("memos/1", "Hello #work #ideas\n- [ ] task", { pinned: true });
    const m2 = makeMemo("memos/2", "Second #work https://example.com");
    const archived = makeMemo("memos/3", "Old #archive", { state: State.ARCHIVED });

    const stats = computeLocalUserStats("users/alice", [m1, m2, archived], 'creator == "users/alice"', State.NORMAL);
    expect(stats.name).toBe("users/alice/stats");
    expect(stats.totalMemoCount).toBe(2);
    expect(stats.tagCounts).toEqual({ work: 2, ideas: 1 });
    expect(stats.pinnedMemos).toEqual(["memos/1"]);
    expect(stats.memoCreatedTimestamps).toHaveLength(2);
    expect(stats.memoUpdatedTimestamps).toHaveLength(2);
    expect(stats.memoTypeStats?.todoCount).toBe(1);
    expect(stats.memoTypeStats?.undoCount).toBe(1);
    expect(stats.memoTypeStats?.linkCount).toBe(1);
  });
});
