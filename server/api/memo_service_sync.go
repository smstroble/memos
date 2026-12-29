package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	apipb "github.com/usememos/memos/proto/gen/api"
	"github.com/usememos/memos/store"
)

const (
	// idempotencyKeyHeader is the HTTP/Connect header carrying a client-generated
	// idempotency key for mutating RPCs.
	idempotencyKeyHeader      = "Idempotency-Key"
	idempotencyKeyMetadataKey = "idempotency-key"
	maxIdempotencyKeyLength   = 128
	idempotencyRecordTTL      = 7 * 24 * time.Hour

	defaultMemoChangesPageSize = 100
	maxMemoChangesPageSize     = 500
)

func extractIdempotencyKey(ctx context.Context) (string, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", nil
	}
	values := md.Get(idempotencyKeyMetadataKey)
	if len(values) == 0 {
		return "", nil
	}
	key := strings.TrimSpace(values[0])
	if key == "" {
		return "", nil
	}
	if len(key) > maxIdempotencyKeyLength {
		return "", status.Errorf(codes.InvalidArgument, "idempotency key exceeds maximum length of %d", maxIdempotencyKeyLength)
	}
	for i := range len(key) {
		if key[i] < 0x21 || key[i] > 0x7e {
			return "", status.Errorf(codes.InvalidArgument, "idempotency key must contain printable ASCII characters")
		}
	}
	return key, nil
}

func hashProtoRequest(msg proto.Message) (string, error) {
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(msg)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// replayIdempotency checks for a previously completed response under (userID, method, key).
// Returns (true, nil) when out has been populated from the stored response.
func (s *APIService) replayIdempotency(ctx context.Context, userID int32, method, key, requestHash string, out proto.Message) (bool, error) {
	if key == "" {
		return false, nil
	}
	record, err := s.Store.GetIdempotencyRecord(ctx, userID, method, key)
	if err != nil {
		return false, status.Errorf(codes.Internal, "failed to look up idempotency record: %v", err)
	}
	if record == nil || record.ExpiresTs < time.Now().Unix() {
		return false, nil
	}
	if record.RequestHash != requestHash {
		return false, status.Errorf(codes.InvalidArgument, "idempotency key reused with a different request payload")
	}
	if err := proto.Unmarshal(record.ResponseBytes, out); err != nil {
		return false, status.Errorf(codes.Internal, "failed to decode stored idempotency response: %v", err)
	}
	return true, nil
}

func (s *APIService) saveIdempotency(ctx context.Context, userID int32, method, key, requestHash string, response proto.Message) {
	if key == "" || response == nil {
		return
	}
	raw, err := proto.Marshal(response)
	if err != nil {
		slog.Warn("Failed to marshal idempotency response", slog.String("method", method), slog.Any("err", err))
		return
	}
	now := time.Now().Unix()
	record := &store.IdempotencyRecord{
		UserID:         userID,
		Method:         method,
		IdempotencyKey: key,
		RequestHash:    requestHash,
		ResponseBytes:  raw,
		CreatedTs:      now,
		ExpiresTs:      now + int64(idempotencyRecordTTL.Seconds()),
	}
	if err := s.Store.UpsertIdempotencyRecord(ctx, record); err != nil {
		slog.Warn("Failed to persist idempotency record", slog.String("method", method), slog.Any("err", err))
	}
	// Best-effort opportunistic cleanup of expired records.
	if now%64 == 0 {
		_ = s.Store.DeleteExpiredIdempotencyRecords(ctx, now)
	}
}

func (s *APIService) recordMemoChange(ctx context.Context, creatorID int32, memoUID string, action store.MemoChangeAction) {
	if creatorID <= 0 || memoUID == "" {
		return
	}
	_, err := s.Store.AppendMemoChangeLog(ctx, &store.MemoChangeLog{
		MemoUID:   memoUID,
		CreatorID: creatorID,
		Action:    action,
		ChangedTs: time.Now().Unix(),
	})
	if err != nil {
		slog.Warn("Failed to append memo change log",
			slog.Int64("creator_id", int64(creatorID)),
			slog.String("memo_uid", memoUID),
			slog.String("action", string(action)),
			slog.Any("err", err),
		)
	}
}

// ListMemoChanges lists incremental memo changes for the authenticated user since a change sequence cursor.
func (s *APIService) ListMemoChanges(ctx context.Context, request *apipb.ListMemoChangesRequest) (*apipb.ListMemoChangesResponse, error) {
	user, err := s.fetchCurrentUser(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to get current user")
	}
	if user == nil {
		return nil, status.Errorf(codes.Unauthenticated, "user not authenticated")
	}

	if request.SinceSeq < 0 {
		return nil, status.Errorf(codes.InvalidArgument, "since_seq must be non-negative")
	}

	// Cursor probe: since_seq == 0 returns the current latest sequence so a
	// freshly bootstrapped client can start incremental syncing from this point.
	if request.SinceSeq == 0 {
		latestSeq, err := s.Store.GetLatestMemoChangeSeq(ctx, user.ID)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "failed to get latest memo change sequence: %v", err)
		}
		return &apipb.ListMemoChangesResponse{
			Memos:            []*apipb.Memo{},
			DeletedMemoNames: []string{},
			NextSeq:          latestSeq,
			HasMore:          false,
		}, nil
	}

	pageSize := int(request.PageSize)
	if pageSize <= 0 {
		pageSize = defaultMemoChangesPageSize
	}
	pageSize = min(pageSize, maxMemoChangesPageSize)

	entries, err := s.Store.ListMemoChangeLogs(ctx, &store.FindMemoChangeLog{
		CreatorID: user.ID,
		SinceSeq:  request.SinceSeq,
		Limit:     pageSize + 1,
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to list memo changes: %v", err)
	}

	hasMore := false
	if len(entries) > pageSize {
		hasMore = true
		entries = entries[:pageSize]
	}

	if len(entries) == 0 {
		return &apipb.ListMemoChangesResponse{
			Memos:            []*apipb.Memo{},
			DeletedMemoNames: []string{},
			NextSeq:          request.SinceSeq,
			HasMore:          false,
		}, nil
	}

	nextSeq := entries[len(entries)-1].Seq
	// Fold multiple events for the same memo UID in sequence order so the latest action wins.
	latestAction := make(map[string]store.MemoChangeAction, len(entries))
	orderedUIDs := make([]string, 0, len(entries))
	for _, entry := range entries {
		if _, seen := latestAction[entry.MemoUID]; !seen {
			orderedUIDs = append(orderedUIDs, entry.MemoUID)
		}
		latestAction[entry.MemoUID] = entry.Action
	}

	upsertUIDs := make([]string, 0, len(orderedUIDs))
	deletedNames := make([]string, 0)
	for _, uid := range orderedUIDs {
		if latestAction[uid] == store.MemoChangeActionDelete {
			deletedNames = append(deletedNames, buildMemoName(uid))
		} else {
			upsertUIDs = append(upsertUIDs, uid)
		}
	}

	memoMessages := []*apipb.Memo{}
	if len(upsertUIDs) > 0 {
		// Creator sees both NORMAL and ARCHIVED memos in their own library.
		memos, err := s.Store.ListMemos(ctx, &store.FindMemo{
			UIDList:   upsertUIDs,
			CreatorID: &user.ID,
		})
		if err != nil {
			return nil, status.Errorf(codes.Internal, "failed to load changed memos: %v", err)
		}
		foundUIDs := make(map[string]struct{}, len(memos))
		for _, memo := range memos {
			foundUIDs[memo.UID] = struct{}{}
		}
		// Any upserted memo that was subsequently deleted becomes a deletion tombstone.
		for _, uid := range upsertUIDs {
			if _, ok := foundUIDs[uid]; !ok {
				deletedNames = append(deletedNames, buildMemoName(uid))
			}
		}
		if len(memos) > 0 {
			memoMessages, err = s.convertMemosFromStore(ctx, memos)
			if err != nil {
				return nil, err
			}
		}
	}

	return &apipb.ListMemoChangesResponse{
		Memos:            memoMessages,
		DeletedMemoNames: deletedNames,
		NextSeq:          nextSeq,
		HasMore:          hasMore,
	}, nil
}
