package mysql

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
	res, err := d.db.ExecContext(
		ctx,
		"INSERT INTO memo_change_log (memo_uid, creator_id, action, changed_ts) VALUES (?, ?, ?, ?)",
		entry.MemoUID, entry.CreatorID, string(entry.Action), changedTs,
	)
	if err != nil {
		return nil, errors.Wrap(err, "failed to append memo change log")
	}
	seq, err := res.LastInsertId()
	if err != nil {
		return nil, errors.Wrap(err, "failed to read memo change log seq")
	}
	entry.Seq = seq
	entry.ChangedTs = changedTs
	return entry, nil
}

func (d *DB) ListMemoChangeLogs(ctx context.Context, find *store.FindMemoChangeLog) ([]*store.MemoChangeLog, error) {
	query := "SELECT seq, memo_uid, creator_id, action, changed_ts FROM memo_change_log WHERE creator_id = ? AND seq > ? ORDER BY seq ASC"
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

func (d *DB) GetMemoChangeSeqBounds(ctx context.Context, creatorID int32) (int64, int64, error) {
	var minSeq, maxSeq sql.NullInt64
	err := d.db.QueryRowContext(
		ctx,
		"SELECT MIN(seq), MAX(seq) FROM memo_change_log WHERE creator_id = ?",
		creatorID,
	).Scan(&minSeq, &maxSeq)
	if err != nil {
		return 0, 0, errors.Wrap(err, "failed to get memo change seq bounds")
	}
	if !minSeq.Valid || !maxSeq.Valid {
		return 0, 0, nil
	}
	return minSeq.Int64, maxSeq.Int64, nil
}

func (d *DB) GetLatestMemoChangeTs(ctx context.Context, creatorID int32, memoUID string) (int64, error) {
	var maxTs sql.NullInt64
	err := d.db.QueryRowContext(
		ctx,
		"SELECT MAX(changed_ts) FROM memo_change_log WHERE creator_id = ? AND memo_uid = ? AND action = ?",
		creatorID, memoUID, string(store.MemoChangeActionUpsert),
	).Scan(&maxTs)
	if err != nil {
		return 0, errors.Wrap(err, "failed to get latest memo change ts")
	}
	if !maxTs.Valid {
		return 0, nil
	}
	return maxTs.Int64, nil
}

func (d *DB) PruneMemoChangeLogs(ctx context.Context, creatorID int32, keepCount int) error {
	if keepCount <= 0 {
		return nil
	}
	var cutoff sql.NullInt64
	err := d.db.QueryRowContext(
		ctx,
		"SELECT seq FROM memo_change_log WHERE creator_id = ? ORDER BY seq DESC LIMIT 1 OFFSET ?",
		creatorID, keepCount-1,
	).Scan(&cutoff)
	if errors.Is(err, sql.ErrNoRows) || !cutoff.Valid {
		return nil
	}
	if err != nil {
		return errors.Wrap(err, "failed to compute memo change log prune cutoff")
	}
	if _, err := d.db.ExecContext(
		ctx,
		"DELETE FROM memo_change_log WHERE creator_id = ? AND seq < ?",
		creatorID, cutoff.Int64,
	); err != nil {
		return errors.Wrap(err, "failed to prune memo change logs")
	}
	return nil
}

func (d *DB) GetIdempotencyRecord(ctx context.Context, userID int32, method, key string) (*store.IdempotencyRecord, error) {
	var rec store.IdempotencyRecord
	err := d.db.QueryRowContext(
		ctx,
		"SELECT user_id, method, idempotency_key, request_hash, response_bytes, created_ts, expires_ts FROM idempotency_record WHERE user_id = ? AND method = ? AND idempotency_key = ?",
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
		 ON DUPLICATE KEY UPDATE
		   request_hash = ?,
		   response_bytes = ?,
		   created_ts = ?,
		   expires_ts = ?`,
		record.UserID, record.Method, record.IdempotencyKey, record.RequestHash, record.ResponseBytes, createdTs, record.ExpiresTs,
		record.RequestHash, record.ResponseBytes, createdTs, record.ExpiresTs,
	)
	if err != nil {
		return errors.Wrap(err, "failed to upsert idempotency record")
	}
	return nil
}

func (d *DB) DeleteExpiredIdempotencyRecords(ctx context.Context, beforeTs int64) error {
	if _, err := d.db.ExecContext(ctx, "DELETE FROM idempotency_record WHERE expires_ts < ?", beforeTs); err != nil {
		return errors.Wrap(err, "failed to delete expired idempotency records")
	}
	return nil
}
