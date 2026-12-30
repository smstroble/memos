CREATE TABLE IF NOT EXISTS memo_change_log (
  seq        INTEGER PRIMARY KEY AUTOINCREMENT,
  memo_uid   TEXT    NOT NULL,
  creator_id INTEGER NOT NULL,
  action     TEXT    NOT NULL CHECK (action IN ('UPSERT', 'DELETE')),
  changed_ts BIGINT  NOT NULL DEFAULT (strftime('%s', 'now'))
);

CREATE INDEX IF NOT EXISTS idx_memo_change_log_creator_seq ON memo_change_log(creator_id, seq);
CREATE INDEX IF NOT EXISTS idx_memo_change_log_creator_memo_action_ts ON memo_change_log(creator_id, memo_uid, action, changed_ts);

CREATE TABLE IF NOT EXISTS idempotency_record (
  user_id         INTEGER NOT NULL,
  method          TEXT    NOT NULL,
  idempotency_key TEXT    NOT NULL,
  request_hash    TEXT    NOT NULL,
  response_bytes  BLOB    NOT NULL,
  created_ts      BIGINT  NOT NULL DEFAULT (strftime('%s', 'now')),
  expires_ts      BIGINT  NOT NULL,
  PRIMARY KEY (user_id, method, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_idempotency_record_expires_ts ON idempotency_record(expires_ts);
