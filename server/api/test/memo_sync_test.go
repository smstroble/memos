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

	baseTime := time.Now().UTC().Truncate(time.Second)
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
	require.Equal(t, "newer device edit", staleResp.Content)

	// Older offline delete at baseTime + 10s loses to the newer edit at baseTime + 20s.
	_, err = ts.Service.DeleteMemo(withIdempotencyKey(userCtx, "del-stale"), &apipb.DeleteMemoRequest{
		Name:            created.Name,
		AllowMissing:    true,
		ClientWriteTime: timestamppb.New(olderTime),
	})
	require.NoError(t, err)

	stillThere, err := ts.Service.GetMemo(userCtx, &apipb.GetMemoRequest{Name: created.Name})
	require.NoError(t, err)
	require.Equal(t, "newer device edit", stillThere.Content)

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
	require.Equal(t, delta.NextSeq, emptyDelta.NextSeq)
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

	// Replaying the same spec with a fresh upload session returns the existing attachment immediately.
	replay, err := ts.Service.UploadAttachment(userCtx, &apipb.UploadAttachmentRequest{
		Upload:      &apipb.UploadAttachmentRequest_Spec{Spec: spec},
		WriteOffset: 0,
		Data:        payload,
		FinishWrite: true,
	})
	require.NoError(t, err)
	require.NotNil(t, replay.Attachment)
	require.Equal(t, first.Attachment.Name, replay.Attachment.Name)
	require.Equal(t, int64(len(payload)), replay.CommittedSize)
}
