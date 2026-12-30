package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"hash/fnv"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	apipb "github.com/usememos/memos/proto/gen/api"
	"github.com/usememos/memos/store"
)

const (
	// idempotencyKeyHeader is the HTTP/Connect header carrying a client-generated
	// idempotency key for mutating RPCs.
	idempotencyKeyHeader      = "Idempotency-Key"
	idempotencyKeyMetadataKey = "idempotency-key"
	maxIdempotencyKeyLength   = 128
	idempotencyRecordTTL      = 24 * time.Hour
	idempotencyCleanupModulus = 64

	// maxClientClockSkewSeconds caps how far in the future a client-supplied
	// client_write_time may be accepted for LWW comparison; stored UpdatedTs
	// is never advanced past server now to prevent future-timestamp write locks.
	maxClientClockSkewSeconds = 60

	// memoChangeLogRetentionLimit caps per-creator change log rows; clients behind
	// the retained floor receive reset_required = true and re-bootstrap cleanly.
	memoChangeLogRetentionLimit = 5000
	memoChangeLogPruneModulus   = 128

	defaultMemoChangesPageSize = 100
	maxMemoChangesPageSize     = 500
)

// idempotencyOutcome stores minimal outcome metadata instead of full plaintext
// memo blobs. Memo replays re-fetch through GetMemo so live authorization and
// deletion checks are always enforced.
type idempotencyOutcome struct {
	MemoName string `json:"memo_name,omitempty"`
	// NameOnly is true when a Space admin archived or made private another user's memo,
	// ending their read access so replays must return the memo name rather than calling GetMemo.
	NameOnly bool `json:"name_only,omitempty"`
}

// idempotencyScope coordinates per-key serialization, replay detection, and
// outcome persistence for one mutating RPC call.
type idempotencyScope struct {
	service     *APIService
	userID      int32
	method      string
	key         string
	requestHash string
	unlock      func()
}

func (s *APIService) lockIdempotencyKey(userID int32, method, key string) func() {
	h := fnv.New32a()
	_, _ = h.Write([]byte(strconv.FormatInt(int64(userID), 10)))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(method))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(key))
	stripe := &s.idempotencyLocks[h.Sum32()%uint32(len(s.idempotencyLocks))]
	stripe.Lock()
	return stripe.Unlock
}

// lockMemoWrite serializes concurrent UpdateMemo/DeleteMemo mutations targeting the
// same memo UID across distinct Idempotency-Keys so LWW timestamp checks and DB commits
// cannot interleave. Strict lock hierarchy: idempotencyLocks -> memoWriteLocks -> changeLogLocks.
func (s *APIService) lockMemoWrite(memoUID string) func() {
	h := fnv.New32a()
	_, _ = h.Write([]byte(memoUID))
	stripe := &s.memoWriteLocks[h.Sum32()%uint32(len(s.memoWriteLocks))]
	stripe.Lock()
	var once sync.Once
	return func() {
		once.Do(stripe.Unlock)
	}
}

func extractIdempotencyKey(ctx context.Context) (string, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", nil
	}
	values := md.Get(idempotencyKeyMetadataKey)
	if len(values) == 0 {
		return "", nil
	}
	if len(values) > 1 {
		return "", status.Errorf(codes.InvalidArgument, "multiple idempotency keys are not allowed")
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

// beginIdempotency validates any Idempotency-Key header, acquires the per-key
// stripe lock to prevent concurrent duplicate execution, and checks whether an
// identical request has already completed. Callers must defer scope.release().
func (s *APIService) beginIdempotency(
	ctx context.Context,
	userID int32,
	method string,
	request proto.Message,
) (*idempotencyScope, *idempotencyOutcome, error) {
	key, err := extractIdempotencyKey(ctx)
	if err != nil {
		return nil, nil, err
	}
	scope := &idempotencyScope{
		service: s,
		userID:  userID,
		method:  method,
		key:     key,
	}
	if key == "" {
		return scope, nil, nil
	}
	reqHash, err := hashProtoRequest(request)
	if err != nil {
		return nil, nil, status.Errorf(codes.Internal, "failed to hash request: %v", err)
	}
	scope.requestHash = reqHash
	scope.unlock = s.lockIdempotencyKey(userID, method, key)

	record, err := s.Store.GetIdempotencyRecord(ctx, userID, method, key)
	if err != nil {
		scope.release()
		return nil, nil, status.Errorf(codes.Internal, "failed to look up idempotency record: %v", err)
	}
	if record == nil || record.ExpiresTs < time.Now().Unix() {
		return scope, nil, nil
	}
	if record.RequestHash != reqHash {
		scope.release()
		return nil, nil, status.Errorf(codes.InvalidArgument, "idempotency key reused with a different request payload")
	}
	var outcome idempotencyOutcome
	if len(record.ResponseBytes) > 0 {
		if err := json.Unmarshal(record.ResponseBytes, &outcome); err != nil {
			scope.release()
			return nil, nil, status.Errorf(codes.Internal, "failed to decode stored idempotency outcome: %v", err)
		}
	}
	return scope, &outcome, nil
}

func (sc *idempotencyScope) release() {
	if sc != nil && sc.unlock != nil {
		unlock := sc.unlock
		sc.unlock = nil
		unlock()
	}
}

const (
	postCommitSyncTimeout = 5 * time.Second
	postCommitMaxAttempts = 3
)

func detachedSyncContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), postCommitSyncTimeout)
}

func retrySyncWrite(ctx context.Context, op func(context.Context) error) error {
	var err error
	for attempt := range postCommitMaxAttempts {
		if err = op(ctx); err == nil {
			return nil
		}
		if ctx.Err() != nil || attempt == postCommitMaxAttempts-1 {
			return err
		}
		delay := time.Duration(25*(1<<attempt)) * time.Millisecond
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return err
		case <-timer.C:
		}
	}
	return err
}

func (sc *idempotencyScope) saveOutcome(ctx context.Context, outcome idempotencyOutcome) {
	if sc == nil || sc.key == "" {
		return
	}
	raw, err := json.Marshal(outcome)
	if err != nil {
		slog.Warn("Failed to marshal idempotency outcome", slog.String("method", sc.method), slog.Any("err", err))
		return
	}
	now := time.Now().Unix()
	record := &store.IdempotencyRecord{
		UserID:         sc.userID,
		Method:         sc.method,
		IdempotencyKey: sc.key,
		RequestHash:    sc.requestHash,
		ResponseBytes:  raw,
		CreatedTs:      now,
		ExpiresTs:      now + int64(idempotencyRecordTTL.Seconds()),
	}
	syncCtx, cancel := detachedSyncContext(ctx)
	defer cancel()
	if err := retrySyncWrite(syncCtx, func(c context.Context) error {
		return sc.service.Store.UpsertIdempotencyRecord(c, record)
	}); err != nil {
		slog.Warn("Failed to persist idempotency record", slog.String("method", sc.method), slog.Any("err", err))
	}
	if sc.service.idempotencyWrites.Add(1)%idempotencyCleanupModulus == 0 {
		if err := sc.service.Store.DeleteExpiredIdempotencyRecords(syncCtx, now); err != nil {
			slog.Warn("Failed to delete expired idempotency records", slog.Any("err", err))
		}
	}
}

// effectiveClientWriteTs clamps a client-supplied LWW write timestamp to protect
// against malicious or misconfigured clocks writing far-future UpdatedTs values.
// Returns (compareTs, persistTs): compareTs allows slight forward clock skew for
// LWW ordering, while persistTs never exceeds server now.
func effectiveClientWriteTs(ts *timestamppb.Timestamp, now int64) (compareTs int64, persistTs int64) {
	raw := ts.AsTime().Unix()
	compareTs = min(raw, now+maxClientClockSkewSeconds)
	persistTs = min(raw, now)
	return compareTs, persistTs
}

func (s *APIService) latestServerWriteTs(ctx context.Context, memo *store.Memo, now int64) int64 {
	latest := min(memo.UpdatedTs, now)
	changeTs, err := s.Store.GetLatestMemoChangeTs(ctx, memo.CreatorID, memo.UID)
	if err != nil {
		slog.Warn("Failed to read latest memo change ts for LWW",
			slog.Int64("creator_id", int64(memo.CreatorID)),
			slog.String("memo_uid", memo.UID),
			slog.Any("err", err),
		)
		return latest
	}
	return max(latest, min(changeTs, now))
}

func (s *APIService) recordMemoChangeByMemoID(ctx context.Context, memoID *int32, action store.MemoChangeAction) {
	if memoID == nil || *memoID <= 0 {
		return
	}
	syncCtx, cancel := detachedSyncContext(ctx)
	defer cancel()
	memo, err := s.Store.GetMemo(syncCtx, &store.FindMemo{ID: memoID, ExcludeContent: true})
	if err != nil {
		slog.Warn("Failed to look up memo for change log", slog.Int64("memo_id", int64(*memoID)), slog.Any("err", err))
		return
	}
	if memo == nil {
		return
	}
	s.recordMemoChange(syncCtx, memo.CreatorID, memo.UID, action)
}

func (s *APIService) recordParentMemoChange(ctx context.Context, parentUID *string, reason string) {
	if parentUID == nil || *parentUID == "" {
		return
	}
	syncCtx, cancel := detachedSyncContext(ctx)
	defer cancel()
	parent, parentErr := s.Store.GetMemo(syncCtx, &store.FindMemo{UID: parentUID, ExcludeContent: true})
	if parentErr != nil {
		slog.Warn("Failed to load parent memo for change log",
			slog.String("reason", reason),
			slog.String("parent_uid", *parentUID),
			slog.Any("err", parentErr),
		)
		return
	}
	if parent != nil {
		s.recordMemoChangeAt(syncCtx, parent.CreatorID, parent.UID, store.MemoChangeActionUpsert, min(parent.UpdatedTs, time.Now().Unix()))
	}
}

func (s *APIService) recordMemoChange(ctx context.Context, creatorID int32, memoUID string, action store.MemoChangeAction) {
	s.recordMemoChangeAt(ctx, creatorID, memoUID, action, time.Now().Unix())
}

func (s *APIService) recordMemoChangeAt(ctx context.Context, creatorID int32, memoUID string, action store.MemoChangeAction, changedTs int64) {
	if creatorID <= 0 || memoUID == "" {
		return
	}
	if changedTs <= 0 {
		changedTs = time.Now().Unix()
	}
	syncCtx, cancel := detachedSyncContext(ctx)
	defer cancel()
	stripe := &s.changeLogLocks[uint32(creatorID)%uint32(len(s.changeLogLocks))]
	stripe.Lock()
	var entry *store.MemoChangeLog
	err := retrySyncWrite(syncCtx, func(c context.Context) error {
		var appendErr error
		entry, appendErr = s.Store.AppendMemoChangeLog(c, &store.MemoChangeLog{
			MemoUID:   memoUID,
			CreatorID: creatorID,
			Action:    action,
			ChangedTs: changedTs,
		})
		return appendErr
	})
	stripe.Unlock()
	if err != nil {
		slog.Warn("Failed to append memo change log",
			slog.Int64("creator_id", int64(creatorID)),
			slog.String("memo_uid", memoUID),
			slog.String("action", string(action)),
			slog.Any("err", err),
		)
		return
	}
	if entry != nil && s.changeLogWrites[uint32(creatorID)%uint32(len(s.changeLogWrites))].Add(1)%memoChangeLogPruneModulus == 0 {
		if err := s.Store.PruneMemoChangeLogs(syncCtx, creatorID, memoChangeLogRetentionLimit); err != nil {
			slog.Warn("Failed to prune memo change logs", slog.Int64("creator_id", int64(creatorID)), slog.Any("err", err))
		}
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

	minSeq, maxSeq, err := s.Store.GetMemoChangeSeqBounds(ctx, user.ID)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to get memo change sequence bounds: %v", err)
	}

	// Cursor probe: since_seq == 0 returns the current latest sequence so a
	// freshly bootstrapped client can start incremental syncing from this point.
	if request.SinceSeq == 0 {
		return &apipb.ListMemoChangesResponse{
			Memos:            []*apipb.Memo{},
			DeletedMemoNames: []string{},
			NextSeq:          maxSeq,
			HasMore:          false,
		}, nil
	}

	// Detect database restore/reset (client ahead of server) or pruned history
	// (client behind retained floor) so the client re-bootstraps cleanly.
	if request.SinceSeq > maxSeq || (minSeq > 0 && request.SinceSeq < minSeq-1) {
		return &apipb.ListMemoChangesResponse{
			Memos:            []*apipb.Memo{},
			DeletedMemoNames: []string{},
			NextSeq:          maxSeq,
			HasMore:          false,
			ResetRequired:    true,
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

	// Re-check the retained sequence floor after reading the log so a concurrent
	// PruneMemoChangeLogs call between the pre-check and the scan cannot silently
	// skip pruned rows and advance the client's cursor past them.
	postMinSeq, postMaxSeq, err := s.Store.GetMemoChangeSeqBounds(ctx, user.ID)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to re-check memo change sequence bounds: %v", err)
	}
	if postMinSeq > 0 && request.SinceSeq < postMinSeq-1 {
		return &apipb.ListMemoChangesResponse{
			Memos:            []*apipb.Memo{},
			DeletedMemoNames: []string{},
			NextSeq:          max(maxSeq, postMaxSeq),
			HasMore:          false,
			ResetRequired:    true,
		}, nil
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
		// Enforce live read access (including Space membership for SPACE memos) while
		// still including both NORMAL and ARCHIVED memos authored by this user.
		memos, err := s.Store.ListMemos(ctx, &store.FindMemo{
			UIDList:   upsertUIDs,
			CreatorID: &user.ID,
			Access:    newMemoAccessScope(user, true),
		})
		if err != nil {
			return nil, status.Errorf(codes.Internal, "failed to load changed memos: %v", err)
		}
		foundUIDs := make(map[string]struct{}, len(memos))
		for _, memo := range memos {
			foundUIDs[memo.UID] = struct{}{}
		}
		// Any upserted memo that was subsequently deleted or whose Space access was
		// revoked becomes a deletion tombstone so the client purges its local copy.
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
