package sqlite

import (
	"context"
	"database/sql"
	"time"

	"github.com/pkg/errors"

	"github.com/usememos/memos/store"
)

func (d *DB) AppendMemoChangeLog(ctx context.Context, entry *store.MemoChangeLog) (*store.MemoChangeLog, error) {
	changedTs := entry.ChangedTs
	if changedTs == 0 {
		changedTs = time.Now().Unix()
	}
	err := d.db.QueryRowContext(
		ctx,
		"INSERT INTO `memo_change_log` (`memo_uid`, `creator_id`, `action`, `changed_ts`) VALUES (?, ?, ?, ?) RETURNING `seq`, `changed_ts`",
		entry.MemoUID, entry.CreatorID, string(entry.Action), changedTs,
	).Scan(&entry.Seq, &entry.ChangedTs)
	if err != nil {
		return nil, errors.Wrap(err, "failed to append memo change log")
	}
	return entry, nil
}

func (d *DB) ListMemoChangeLogs(ctx context.Context, find *store.FindMemoChangeLog) ([]*store.MemoChangeLog, error) {
	query := "SELECT `seq`, `memo_uid`, `creator_id`, `action`, `changed_ts` FROM `memo_change_log` WHERE `creator_id` = ? AND `seq` > ? ORDER BY `seq` ASC"
	args := []any{find.CreatorID, find.SinceSeq}
	if find.Limit > 0 {
		query += " LIMIT ?"
		args = append(args, find.Limit)
	}
	rows, err := d.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, errors.Wrap(err, "failed to list memo change logs")
	}
	defer rows.Close()

	list := make([]*store.MemoChangeLog, 0)
	for rows.Next() {
		var entry store.MemoChangeLog
		var action string
		if err := rows.Scan(&entry.Seq, &entry.MemoUID, &entry.CreatorID, &action, &entry.ChangedTs); err != nil {
			return nil, errors.Wrap(err, "failed to scan memo change log")
		}
		entry.Action = store.MemoChangeAction(action)
		list = append(list, &entry)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.Wrap(err, "failed to iterate memo change logs")
	}
	return list, nil
}

func (d *DB) GetLatestMemoChangeSeq(ctx context.Context, creatorID int32) (int64, error) {
	var seq sql.NullInt64
	err := d.db.QueryRowContext(
		ctx,
		"SELECT MAX(`seq`) FROM `memo_change_log` WHERE `creator_id` = ?",
		creatorID,
	).Scan(&seq)
	if err != nil {
		return 0, errors.Wrap(err, "failed to get latest memo change seq")
	}
	if !seq.Valid {
		return 0, nil
	}
	return seq.Int64, nil
}

func (d *DB) GetIdempotencyRecord(ctx context.Context, userID int32, method, key string) (*store.IdempotencyRecord, error) {
	var rec store.IdempotencyRecord
	err := d.db.QueryRowContext(
		ctx,
		"SELECT `user_id`, `method`, `idempotency_key`, `request_hash`, `response_bytes`, `created_ts`, `expires_ts` FROM `idempotency_record` WHERE `user_id` = ? AND `method` = ? AND `idempotency_key` = ?",
		userID, method, key,
	).Scan(&rec.UserID, &rec.Method, &rec.IdempotencyKey, &rec.RequestHash, &rec.ResponseBytes, &rec.CreatedTs, &rec.ExpiresTs)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.Wrap(err, "failed to get idempotency record")
	}
	return &rec, nil
}

func (d *DB) UpsertIdempotencyRecord(ctx context.Context, record *store.IdempotencyRecord) error {
	createdTs := record.CreatedTs
	if createdTs == 0 {
		createdTs = time.Now().Unix()
	}
	_, err := d.db.ExecContext(
		ctx,
		`INSERT INTO idempotency_record (user_id, method, idempotency_key, request_hash, response_bytes, created_ts, expires_ts)
		 VALUES (?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT (user_id, method, idempotency_key) DO UPDATE SET
		   request_hash = excluded.request_hash,
		   response_bytes = excluded.response_bytes,
		   created_ts = excluded.created_ts,
		   expires_ts = excluded.expires_ts`,
		record.UserID, record.Method, record.IdempotencyKey, record.RequestHash, record.ResponseBytes, createdTs, record.ExpiresTs,
	)
	if err != nil {
		return errors.Wrap(err, "failed to upsert idempotency record")
	}
	return nil
}

func (d *DB) DeleteExpiredIdempotencyRecords(ctx context.Context, beforeTs int64) error {
	if _, err := d.db.ExecContext(ctx, "DELETE FROM `idempotency_record` WHERE `expires_ts` < ?", beforeTs); err != nil {
		return errors.Wrap(err, "failed to delete expired idempotency records")
	}
	return nil
}
