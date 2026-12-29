CREATE TABLE IF NOT EXISTS `memo_change_log` (
  `seq`        BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
  `memo_uid`   VARCHAR(256) NOT NULL,
  `creator_id` INT          NOT NULL,
  `action`     VARCHAR(16)  NOT NULL CHECK (`action` IN ('UPSERT', 'DELETE')),
  `changed_ts` BIGINT       NOT NULL DEFAULT (UNIX_TIMESTAMP())
);

CREATE INDEX `idx_memo_change_log_creator_seq` ON `memo_change_log`(`creator_id`, `seq`);

CREATE TABLE IF NOT EXISTS `idempotency_record` (
  `user_id`         INT          NOT NULL,
  `method`          VARCHAR(128) NOT NULL,
  `idempotency_key` VARCHAR(128) NOT NULL,
  `request_hash`    CHAR(64)     NOT NULL,
  `response_bytes`  MEDIUMBLOB   NOT NULL,
  `created_ts`      BIGINT       NOT NULL DEFAULT (UNIX_TIMESTAMP()),
  `expires_ts`      BIGINT       NOT NULL,
  PRIMARY KEY (`user_id`, `method`, `idempotency_key`)
);

CREATE INDEX `idx_idempotency_record_expires_ts` ON `idempotency_record`(`expires_ts`);
