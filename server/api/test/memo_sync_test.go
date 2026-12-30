package test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	apipb "github.com/usememos/memos/proto/gen/api"
	"github.com/usememos/memos/store"
)

func withIdempotencyKey(ctx context.Context, key string) context.Context {
	return metadata.NewIncomingContext(ctx, metadata.Pairs("idempotency-key", key))
}

func TestOfflineSyncCreateMemoIdempotency(t *testing.T) {
	ctx := context.Background()
	ts := NewTestService(t)
	defer ts.Cleanup()

	user, err := ts.CreateRegularUser(ctx, "sync-create-user")
	require.NoError(t, err)
	userCtx := ts.CreateUserContext(ctx, user.ID)

	req := &apipb.CreateMemoRequest{
		MemoId: "client-memo-1",
		Memo: &apipb.Memo{
			Content:    "hello offline world",
			Visibility: apipb.Visibility_PRIVATE,
		},
	}
	first, err := ts.Service.CreateMemo(withIdempotencyKey(userCtx, "key-create-1"), req)
	require.NoError(t, err)

	// Replaying the exact same request with the same Idempotency-Key returns the same memo cleanly.
	second, err := ts.Service.CreateMemo(withIdempotencyKey(userCtx, "key-create-1"), req)
	require.NoError(t, err)
	require.Equal(t, first.Name, second.Name)
	require.Equal(t, first.Content, second.Content)

	// Reusing the same Idempotency-Key with a different payload fails with InvalidArgument.
	different := &apipb.CreateMemoRequest{
		MemoId: "client-memo-2",
		Memo: &apipb.Memo{
			Content:    "different content",
			Visibility: apipb.Visibility_PRIVATE,
		},
	}
	_, err = ts.Service.CreateMemo(withIdempotencyKey(userCtx, "key-create-1"), different)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestOfflineSyncUpdateAndDeleteLWWAndIdempotency(t *testing.T) {
	ctx := context.Background()
	ts := NewTestService(t)
	defer ts.Cleanup()

	user, err := ts.CreateRegularUser(ctx, "sync-lww-user")
	require.NoError(t, err)
	userCtx := ts.CreateUserContext(ctx, user.ID)

	baseTime := time.Now().UTC().Add(-60 * time.Second).Truncate(time.Second)
	created, err := ts.Service.CreateMemo(userCtx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{
			Content:    "initial",
			Visibility: apipb.Visibility_PRIVATE,
			CreateTime: timestamppb.New(baseTime),
			UpdateTime: timestamppb.New(baseTime),
		},
	})
	require.NoError(t, err)

	// Newer edit at baseTime + 20s succeeds.
	newerTime := baseTime.Add(20 * time.Second)
	updated, err := ts.Service.UpdateMemo(withIdempotencyKey(userCtx, "upd-1"), &apipb.UpdateMemoRequest{
		Memo: &apipb.Memo{
			Name:    created.Name,
			Content: "newer device edit",
		},
		UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"content", "update_time"}},
		ClientWriteTime: timestamppb.New(newerTime),
	})
	require.NoError(t, err)
	require.Equal(t, "newer device edit", updated.Content)
	require.Equal(t, newerTime.Unix(), updated.UpdateTime.AsTime().Unix())

	// Replay with same idempotency key succeeds without error.
	replayed, err := ts.Service.UpdateMemo(withIdempotencyKey(userCtx, "upd-1"), &apipb.UpdateMemoRequest{
		Memo: &apipb.Memo{
			Name:    created.Name,
			Content: "newer device edit",
		},
		UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"content", "update_time"}},
		ClientWriteTime: timestamppb.New(newerTime),
	})
	require.NoError(t, err)
	require.Equal(t, updated.Content, replayed.Content)

	// A reaction added at server `now` must trigger delta sync without advancing the memo's
	// LWW write timestamp, so an offline edit dated between baseTime+20s and `now` still wins.
	reaction, err := ts.Service.UpsertMemoReaction(userCtx, &apipb.UpsertMemoReactionRequest{
		Parent: created.Name,
		Reaction: &apipb.Reaction{
			ReactionType: "👍",
		},
	})
	require.NoError(t, err)
	afterReactionTime := baseTime.Add(25 * time.Second)
	afterReactionUpdate, err := ts.Service.UpdateMemo(withIdempotencyKey(userCtx, "upd-after-reaction"), &apipb.UpdateMemoRequest{
		Memo: &apipb.Memo{
			Name:    created.Name,
			Content: "offline edit after reaction",
		},
		UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"content", "update_time"}},
		ClientWriteTime: timestamppb.New(afterReactionTime),
	})
	require.NoError(t, err)
	require.Equal(t, "offline edit after reaction", afterReactionUpdate.Content)
	_, err = ts.Service.DeleteMemoReaction(userCtx, &apipb.DeleteMemoReactionRequest{Name: reaction.Name})
	require.NoError(t, err)

	// Older offline edit at baseTime + 10s loses under LWW: returns newer server version unchanged.
	olderTime := baseTime.Add(10 * time.Second)
	staleResp, err := ts.Service.UpdateMemo(withIdempotencyKey(userCtx, "upd-stale"), &apipb.UpdateMemoRequest{
		Memo: &apipb.Memo{
			Name:    created.Name,
			Content: "stale offline edit",
		},
		UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"content", "update_time"}},
		ClientWriteTime: timestamppb.New(olderTime),
	})
	require.NoError(t, err)
	require.Equal(t, "offline edit after reaction", staleResp.Content)

	// Older offline delete at baseTime + 10s loses to the newer edit at baseTime + 25s
	// and emits an UPSERT so the deleting client's next delta sync restores the surviving memo.
	probeBeforeStaleDel, err := ts.Service.ListMemoChanges(userCtx, &apipb.ListMemoChangesRequest{SinceSeq: 0})
	require.NoError(t, err)

	_, err = ts.Service.DeleteMemo(withIdempotencyKey(userCtx, "del-stale"), &apipb.DeleteMemoRequest{
		Name:            created.Name,
		AllowMissing:    true,
		ClientWriteTime: timestamppb.New(olderTime),
	})
	require.NoError(t, err)

	stillThere, err := ts.Service.GetMemo(userCtx, &apipb.GetMemoRequest{Name: created.Name})
	require.NoError(t, err)
	require.Equal(t, "offline edit after reaction", stillThere.Content)

	restoreDelta, err := ts.Service.ListMemoChanges(userCtx, &apipb.ListMemoChangesRequest{
		SinceSeq: probeBeforeStaleDel.NextSeq,
		PageSize: 100,
	})
	require.NoError(t, err)
	require.Len(t, restoreDelta.Memos, 1)
	require.Equal(t, created.Name, restoreDelta.Memos[0].Name)
	require.Equal(t, "offline edit after reaction", restoreDelta.Memos[0].Content)
	require.Empty(t, restoreDelta.DeletedMemoNames)

	// Newer delete at baseTime + 30s deletes the memo.
	deleteTime := baseTime.Add(30 * time.Second)
	_, err = ts.Service.DeleteMemo(withIdempotencyKey(userCtx, "del-final"), &apipb.DeleteMemoRequest{
		Name:            created.Name,
		AllowMissing:    true,
		ClientWriteTime: timestamppb.New(deleteTime),
	})
	require.NoError(t, err)

	// Retrying delete with allow_missing succeeds idempotently even with a fresh key.
	_, err = ts.Service.DeleteMemo(withIdempotencyKey(userCtx, "del-retry"), &apipb.DeleteMemoRequest{
		Name:         created.Name,
		AllowMissing: true,
	})
	require.NoError(t, err)

	_, err = ts.Service.GetMemo(userCtx, &apipb.GetMemoRequest{Name: created.Name})
	require.Equal(t, codes.NotFound, status.Code(err))

	// Replaying the earlier UpdateMemo idempotency key after deletion re-checks live existence and fails NotFound.
	_, err = ts.Service.UpdateMemo(withIdempotencyKey(userCtx, "upd-1"), &apipb.UpdateMemoRequest{
		Memo: &apipb.Memo{
			Name:    created.Name,
			Content: "newer device edit",
		},
		UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"content", "update_time"}},
		ClientWriteTime: timestamppb.New(newerTime),
	})
	require.Equal(t, codes.NotFound, status.Code(err))
}

func TestOfflineSyncListMemoChanges(t *testing.T) {
	ctx := context.Background()
	ts := NewTestService(t)
	defer ts.Cleanup()

	user, err := ts.CreateRegularUser(ctx, "sync-delta-user")
	require.NoError(t, err)
	userCtx := ts.CreateUserContext(ctx, user.ID)

	// Initial cursor probe before any memos exist returns 0.
	probe, err := ts.Service.ListMemoChanges(userCtx, &apipb.ListMemoChangesRequest{SinceSeq: 0})
	require.NoError(t, err)
	require.Equal(t, int64(0), probe.NextSeq)

	m1, err := ts.Service.CreateMemo(userCtx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{Content: "memo 1", Visibility: apipb.Visibility_PRIVATE},
	})
	require.NoError(t, err)

	// Cursor probe now points at m1's sequence.
	probe, err = ts.Service.ListMemoChanges(userCtx, &apipb.ListMemoChangesRequest{SinceSeq: 0})
	require.NoError(t, err)
	require.Greater(t, probe.NextSeq, int64(0))
	cursor := probe.NextSeq

	// Create m2, edit m1 (archive it), create m3 then delete m3.
	m2, err := ts.Service.CreateMemo(userCtx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{Content: "memo 2", Visibility: apipb.Visibility_PRIVATE},
	})
	require.NoError(t, err)

	_, err = ts.Service.UpdateMemo(userCtx, &apipb.UpdateMemoRequest{
		Memo:       &apipb.Memo{Name: m1.Name, State: apipb.State_ARCHIVED},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"state"}},
	})
	require.NoError(t, err)

	m3, err := ts.Service.CreateMemo(userCtx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{Content: "memo 3", Visibility: apipb.Visibility_PRIVATE},
	})
	require.NoError(t, err)
	_, err = ts.Service.DeleteMemo(userCtx, &apipb.DeleteMemoRequest{Name: m3.Name})
	require.NoError(t, err)

	// Delta pull since cursor returns m1 (archived) + m2 as upserts and m3 as deleted.
	delta, err := ts.Service.ListMemoChanges(userCtx, &apipb.ListMemoChangesRequest{
		SinceSeq: cursor,
		PageSize: 100,
	})
	require.NoError(t, err)
	require.False(t, delta.HasMore)
	require.False(t, delta.ResetRequired)
	require.Greater(t, delta.NextSeq, cursor)

	byName := make(map[string]*apipb.Memo, len(delta.Memos))
	for _, m := range delta.Memos {
		byName[m.Name] = m
	}
	require.Contains(t, byName, m1.Name)
	require.Equal(t, apipb.State_ARCHIVED, byName[m1.Name].State)
	require.Contains(t, byName, m2.Name)
	require.Equal(t, []string{m3.Name}, delta.DeletedMemoNames)

	// Subsequent delta pull with latest cursor returns empty cleanly.
	emptyDelta, err := ts.Service.ListMemoChanges(userCtx, &apipb.ListMemoChangesRequest{
		SinceSeq: delta.NextSeq,
	})
	require.NoError(t, err)
	require.Empty(t, emptyDelta.Memos)
	require.Empty(t, emptyDelta.DeletedMemoNames)
	require.False(t, emptyDelta.ResetRequired)
	require.Equal(t, delta.NextSeq, emptyDelta.NextSeq)

	// A cursor ahead of maxSeq signals reset_required so clients re-bootstrap.
	ahead, err := ts.Service.ListMemoChanges(userCtx, &apipb.ListMemoChangesRequest{
		SinceSeq: delta.NextSeq + 100,
	})
	require.NoError(t, err)
	require.True(t, ahead.ResetRequired)
	require.Equal(t, delta.NextSeq, ahead.NextSeq)
}

func TestOfflineSyncSecurityRevokedSpaceAccessAndFutureTimestampClamp(t *testing.T) {
	ctx := context.Background()
	ts := NewTestService(t)
	defer ts.Cleanup()

	admin, err := ts.CreateRegularUser(ctx, "sync-space-admin")
	require.NoError(t, err)
	member, err := ts.CreateRegularUser(ctx, "sync-space-member")
	require.NoError(t, err)
	adminCtx := ts.CreateUserContext(ctx, admin.ID)
	memberCtx := ts.CreateUserContext(ctx, member.ID)

	space, err := ts.Store.CreateSpace(ctx, &store.Space{UID: "sync-space", Title: "Sync Space"}, admin.ID)
	require.NoError(t, err)
	_, err = ts.InviteAndAcceptSpaceMember(ctx, &store.SpaceMember{
		SpaceID: space.ID,
		UserID:  member.ID,
		Role:    store.SpaceMemberRoleUser,
	}, admin.ID)
	require.NoError(t, err)
	spaceName := "spaces/" + space.UID

	created, err := ts.Service.CreateMemo(withIdempotencyKey(memberCtx, "space-create-1"), &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{
			Content:    "secret space note",
			Space:      &spaceName,
			Visibility: apipb.Visibility_SPACE,
		},
	})
	require.NoError(t, err)

	// Client has already synced past the Space memo's creation before removal.
	probeAfterCreate, err := ts.Service.ListMemoChanges(memberCtx, &apipb.ListMemoChangesRequest{SinceSeq: 0})
	require.NoError(t, err)
	require.Greater(t, probeAfterCreate.NextSeq, int64(0))

	// Remove member from the Space via the API service.
	_, err = ts.Service.DeleteSpaceMember(adminCtx, &apipb.DeleteSpaceMemberRequest{
		Name: spaceName + "/members/" + member.Username,
	})
	require.NoError(t, err)

	// 1. Stale LWW UpdateMemo by removed Space member must NOT leak memo content via buildUpdatedMemoState.
	staleTime := time.Now().UTC().Add(-10 * time.Minute)
	_, err = ts.Service.UpdateMemo(withIdempotencyKey(memberCtx, "space-stale-upd"), &apipb.UpdateMemoRequest{
		Memo: &apipb.Memo{
			Name:    created.Name,
			Content: "stale attempt",
		},
		UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"content"}},
		ClientWriteTime: timestamppb.New(staleTime),
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 2. Replaying CreateMemo Idempotency-Key after Space removal must NOT return cached plaintext.
	_, err = ts.Service.CreateMemo(withIdempotencyKey(memberCtx, "space-create-1"), &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{
			Content:    "secret space note",
			Space:      &spaceName,
			Visibility: apipb.Visibility_SPACE,
		},
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// 3. ListMemoChanges from AFTER the memo's creation must emit a DELETE tombstone so the client purges it.
	delta, err := ts.Service.ListMemoChanges(memberCtx, &apipb.ListMemoChangesRequest{
		SinceSeq: probeAfterCreate.NextSeq,
		PageSize: 100,
	})
	require.NoError(t, err)
	require.Empty(t, delta.Memos)
	require.Contains(t, delta.DeletedMemoNames, created.Name)

	// 3b. Re-inviting and accepting the Space invitation re-emits UPSERT so the replica restores the Space memo.
	reinvite, err := ts.Service.CreateSpaceInvitation(adminCtx, &apipb.CreateSpaceInvitationRequest{
		Parent: spaceName,
		SpaceInvitation: &apipb.SpaceInvitation{
			Invitee: "users/" + member.Username,
			Role:    apipb.SpaceMember_USER,
		},
	})
	require.NoError(t, err)
	_, err = ts.Service.AcceptSpaceInvitation(memberCtx, &apipb.AcceptSpaceInvitationRequest{
		Name: reinvite.Name,
	})
	require.NoError(t, err)
	rejoinDelta, err := ts.Service.ListMemoChanges(memberCtx, &apipb.ListMemoChangesRequest{
		SinceSeq: delta.NextSeq,
		PageSize: 100,
	})
	require.NoError(t, err)
	require.Empty(t, rejoinDelta.DeletedMemoNames)
	require.Len(t, rejoinDelta.Memos, 1)
	require.Equal(t, created.Name, rejoinDelta.Memos[0].Name)

	// 4. DeleteSpace emits DELETE tombstones for every memo deleted with the Space.
	space2, err := ts.Store.CreateSpace(ctx, &store.Space{UID: "sync-space-delete", Title: "Delete Space"}, admin.ID)
	require.NoError(t, err)
	space2Name := "spaces/" + space2.UID
	adminMemo, err := ts.Service.CreateMemo(adminCtx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{
			Content:    "ephemeral space memo",
			Space:      &space2Name,
			Visibility: apipb.Visibility_SPACE,
		},
	})
	require.NoError(t, err)
	adminProbe, err := ts.Service.ListMemoChanges(adminCtx, &apipb.ListMemoChangesRequest{SinceSeq: 0})
	require.NoError(t, err)

	_, err = ts.Service.DeleteSpace(adminCtx, &apipb.DeleteSpaceRequest{Name: space2Name})
	require.NoError(t, err)

	spaceDeleteDelta, err := ts.Service.ListMemoChanges(adminCtx, &apipb.ListMemoChangesRequest{
		SinceSeq: adminProbe.NextSeq,
		PageSize: 100,
	})
	require.NoError(t, err)
	require.Empty(t, spaceDeleteDelta.Memos)
	require.Contains(t, spaceDeleteDelta.DeletedMemoNames, adminMemo.Name)

	// 5. Far-future client_write_time and memo.update_time are clamped to server now
	// and cannot write-lock subsequent offline LWW edits or deletes.
	future := time.Now().UTC().Add(365 * 24 * time.Hour)
	personal, err := ts.Service.CreateMemo(memberCtx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{
			Content:    "personal",
			Visibility: apipb.Visibility_PRIVATE,
			UpdateTime: timestamppb.New(future),
		},
	})
	require.NoError(t, err)
	require.LessOrEqual(t, personal.UpdateTime.AsTime().Unix(), time.Now().Unix()+2)

	nowBefore := time.Now().Unix()
	clamped, err := ts.Service.UpdateMemo(memberCtx, &apipb.UpdateMemoRequest{
		Memo:            &apipb.Memo{Name: personal.Name, Content: "future edit", UpdateTime: timestamppb.New(future)},
		UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"content", "update_time"}},
		ClientWriteTime: timestamppb.New(future),
	})
	require.NoError(t, err)
	require.LessOrEqual(t, clamped.UpdateTime.AsTime().Unix(), time.Now().Unix()+2)
	require.GreaterOrEqual(t, clamped.UpdateTime.AsTime().Unix(), nowBefore-2)

	// Subsequent offline LWW edit with current timestamp succeeds and is not rejected by a future timestamp.
	after, err := ts.Service.UpdateMemo(memberCtx, &apipb.UpdateMemoRequest{
		Memo:            &apipb.Memo{Name: personal.Name, Content: "after future edit"},
		UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"content"}},
		ClientWriteTime: timestamppb.New(time.Now().UTC().Add(2 * time.Second)),
	})
	require.NoError(t, err)
	require.Equal(t, "after future edit", after.Content)

	// Subsequent offline LWW delete with current timestamp also succeeds.
	_, err = ts.Service.DeleteMemo(memberCtx, &apipb.DeleteMemoRequest{
		Name:            personal.Name,
		ClientWriteTime: timestamppb.New(time.Now().UTC().Add(3 * time.Second)),
	})
	require.NoError(t, err)
	_, err = ts.Service.GetMemo(memberCtx, &apipb.GetMemoRequest{Name: personal.Name})
	require.Equal(t, codes.NotFound, status.Code(err))
}

func TestOfflineSyncNestedCommentDeleteTombstones(t *testing.T) {
	ctx := context.Background()
	ts := NewTestService(t)
	defer ts.Cleanup()

	user, err := ts.CreateRegularUser(ctx, "sync-subtree-user")
	require.NoError(t, err)
	userCtx := ts.CreateUserContext(ctx, user.ID)

	root, err := ts.Service.CreateMemo(userCtx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{Content: "root", Visibility: apipb.Visibility_PRIVATE},
	})
	require.NoError(t, err)
	child, err := ts.Service.CreateMemo(userCtx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{Parent: &root.Name, Content: "child", Visibility: apipb.Visibility_PRIVATE},
	})
	require.NoError(t, err)
	grandchild, err := ts.Service.CreateMemo(userCtx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{Parent: &child.Name, Content: "grandchild", Visibility: apipb.Visibility_PRIVATE},
	})
	require.NoError(t, err)

	probe, err := ts.Service.ListMemoChanges(userCtx, &apipb.ListMemoChangesRequest{SinceSeq: 0})
	require.NoError(t, err)

	_, err = ts.Service.DeleteMemo(userCtx, &apipb.DeleteMemoRequest{Name: root.Name})
	require.NoError(t, err)

	delta, err := ts.Service.ListMemoChanges(userCtx, &apipb.ListMemoChangesRequest{
		SinceSeq: probe.NextSeq,
		PageSize: 100,
	})
	require.NoError(t, err)
	require.ElementsMatch(t, []string{root.Name, child.Name, grandchild.Name}, delta.DeletedMemoNames)
}

func TestOfflineSyncUploadAttachmentIdempotency(t *testing.T) {
	ctx := context.Background()
	ts := NewTestService(t)
	defer ts.Cleanup()

	user, err := ts.CreateHostUser(ctx, "attachuser")
	require.NoError(t, err)
	userCtx := ts.CreateUserContext(ctx, user.ID)

	payload := []byte("hello offline pdf payload")
	spec := &apipb.UploadAttachmentSpec{
		Attachment: &apipb.Attachment{
			Filename: "notes.txt",
			Type:     "text/plain",
		},
		TotalSize:    int64(len(payload)),
		AttachmentId: "att-idem-1234567890",
	}

	first, err := ts.Service.UploadAttachment(userCtx, &apipb.UploadAttachmentRequest{
		Upload:      &apipb.UploadAttachmentRequest_Spec{Spec: spec},
		WriteOffset: 0,
		Data:        payload,
		FinishWrite: true,
	})
	require.NoError(t, err)
	require.NotNil(t, first.Attachment)
	require.Equal(t, "attachments/att-idem-1234567890", first.Attachment.Name)

	// Replaying the same spec with a fresh upload session returns the existing attachment immediately
	// with authoritative stored size even if the caller passes a different TotalSize.
	replaySpec := &apipb.UploadAttachmentSpec{
		Attachment:   spec.Attachment,
		TotalSize:    999999,
		AttachmentId: spec.AttachmentId,
	}
	replay, err := ts.Service.UploadAttachment(userCtx, &apipb.UploadAttachmentRequest{
		Upload:      &apipb.UploadAttachmentRequest_Spec{Spec: replaySpec},
		WriteOffset: 0,
		Data:        payload,
		FinishWrite: true,
	})
	require.NoError(t, err)
	require.NotNil(t, replay.Attachment)
	require.Equal(t, first.Attachment.Name, replay.Attachment.Name)
	require.Equal(t, int64(len(payload)), replay.CommittedSize)
}

func TestOfflineSyncDelegatedArchiveIdempotencyReplay(t *testing.T) {
	ctx := context.Background()
	ts := NewTestService(t)
	defer ts.Cleanup()

	admin, err := ts.CreateRegularUser(ctx, "delegated-space-admin")
	require.NoError(t, err)
	member, err := ts.CreateRegularUser(ctx, "delegated-space-member")
	require.NoError(t, err)

	adminCtx := ts.CreateUserContext(ctx, admin.ID)
	memberCtx := ts.CreateUserContext(ctx, member.ID)

	space, err := ts.Store.CreateSpace(ctx, &store.Space{UID: "delegated-space", Title: "Team Space"}, admin.ID)
	require.NoError(t, err)
	_, err = ts.InviteAndAcceptSpaceMember(ctx, &store.SpaceMember{
		SpaceID: space.ID,
		UserID:  member.ID,
		Role:    store.SpaceMemberRoleUser,
	}, admin.ID)
	require.NoError(t, err)
	spaceName := "spaces/" + space.UID

	memo, err := ts.Service.CreateMemo(memberCtx, &apipb.CreateMemoRequest{
		Memo: &apipb.Memo{
			Content:    "Member space note",
			Visibility: apipb.Visibility_SPACE,
			Space:      &spaceName,
		},
	})
	require.NoError(t, err)

	req := &apipb.UpdateMemoRequest{
		Memo:       &apipb.Memo{Name: memo.Name, State: apipb.State_ARCHIVED},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"state"}},
	}
	idemCtx := withIdempotencyKey(adminCtx, "delegated-archive-replay-1")
	first, err := ts.Service.UpdateMemo(idemCtx, req)
	require.NoError(t, err)
	require.Equal(t, memo.Name, first.Name)

	// Replaying the same delegated archive with the same Idempotency-Key must succeed
	// with the name-only response rather than failing GetMemo with PermissionDenied.
	replay, err := ts.Service.UpdateMemo(idemCtx, req)
	require.NoError(t, err)
	require.Equal(t, memo.Name, replay.Name)
}
