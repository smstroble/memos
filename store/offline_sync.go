package store

import "context"

// MemoChangeAction describes the kind of change recorded in memo_change_log.
type MemoChangeAction string

const (
	// MemoChangeActionUpsert records that a memo was created or updated.
	MemoChangeActionUpsert MemoChangeAction = "UPSERT"
	// MemoChangeActionDelete records that a memo was deleted.
	MemoChangeActionDelete MemoChangeAction = "DELETE"
)

// MemoChangeLog is one append-only memo change event for incremental offline sync.
type MemoChangeLog struct {
	Seq       int64
	MemoUID   string
	CreatorID int32
	Action    MemoChangeAction
	ChangedTs int64
}

// FindMemoChangeLog describes a cursor-based read of memo change events.
type FindMemoChangeLog struct {
	CreatorID int32
	SinceSeq  int64
	Limit     int
}

// IdempotencyRecord stores minimal serialized outcome metadata (e.g., memo name)
// for a completed mutating RPC so retries replay safely after live authorization checks.
type IdempotencyRecord struct {
	UserID         int32
	Method         string
	IdempotencyKey string
	RequestHash    string
	ResponseBytes  []byte
	CreatedTs      int64
	ExpiresTs      int64
}

// AppendMemoChangeLog appends one memo change event and returns the stored row with its sequence number.
func (s *Store) AppendMemoChangeLog(ctx context.Context, entry *MemoChangeLog) (*MemoChangeLog, error) {
	return s.driver.AppendMemoChangeLog(ctx, entry)
}

// ListMemoChangeLogs returns memo change log entries for a creator strictly after SinceSeq, ordered by Seq ascending.
func (s *Store) ListMemoChangeLogs(ctx context.Context, find *FindMemoChangeLog) ([]*MemoChangeLog, error) {
	return s.driver.ListMemoChangeLogs(ctx, find)
}

// GetMemoChangeSeqBounds returns the lowest and highest retained memo_change_log sequence numbers
// for a creator, or (0, 0) when no change log entries exist.
func (s *Store) GetMemoChangeSeqBounds(ctx context.Context, creatorID int32) (int64, int64, error) {
	return s.driver.GetMemoChangeSeqBounds(ctx, creatorID)
}

// GetLatestMemoChangeTs returns the maximum changed_ts recorded in memo_change_log
// for UPSERT entries of (creatorID, memoUID), or 0 when none exists.
func (s *Store) GetLatestMemoChangeTs(ctx context.Context, creatorID int32, memoUID string) (int64, error) {
	return s.driver.GetLatestMemoChangeTs(ctx, creatorID, memoUID)
}

// PruneMemoChangeLogs deletes older memo_change_log entries for a creator beyond the newest keepCount rows.
func (s *Store) PruneMemoChangeLogs(ctx context.Context, creatorID int32, keepCount int) error {
	return s.driver.PruneMemoChangeLogs(ctx, creatorID, keepCount)
}

// GetIdempotencyRecord returns the stored idempotency record for (userID, method, key), or nil when absent.
func (s *Store) GetIdempotencyRecord(ctx context.Context, userID int32, method, key string) (*IdempotencyRecord, error) {
	return s.driver.GetIdempotencyRecord(ctx, userID, method, key)
}

// UpsertIdempotencyRecord stores or replaces an idempotency record.
func (s *Store) UpsertIdempotencyRecord(ctx context.Context, record *IdempotencyRecord) error {
	return s.driver.UpsertIdempotencyRecord(ctx, record)
}

// DeleteExpiredIdempotencyRecords removes idempotency records whose expiry precedes beforeTs.
func (s *Store) DeleteExpiredIdempotencyRecords(ctx context.Context, beforeTs int64) error {
	return s.driver.DeleteExpiredIdempotencyRecords(ctx, beforeTs)
}
