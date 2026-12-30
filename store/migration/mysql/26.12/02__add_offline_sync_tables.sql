CREATE TABLE IF NOT EXISTS `memo_change_log` (
  `seq`        BIGINT       NOT NULL AUTO_INCREMENT PRIMARY KEY,
  `memo_uid`   VARCHAR(256) NOT NULL,
  `creator_id` INT          NOT NULL,
  `action`     VARCHAR(16)  NOT NULL CHECK (`action` IN ('UPSERT', 'DELETE')),
  `changed_ts` BIGINT       NOT NULL DEFAULT (UNIX_TIMESTAMP()),
  INDEX `idx_memo_change_log_creator_seq` (`creator_id`, `seq`),
  INDEX `idx_memo_change_log_creator_memo_action_ts` (`creator_id`, `memo_uid`, `action`, `changed_ts`)
);

CREATE TABLE IF NOT EXISTS `idempotency_record` (
  `user_id`         INT          NOT NULL,
  `method`          VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `idempotency_key` VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  `request_hash`    CHAR(64)     NOT NULL,
  `response_bytes`  MEDIUMBLOB   NOT NULL,
  `created_ts`      BIGINT       NOT NULL DEFAULT (UNIX_TIMESTAMP()),
  `expires_ts`      BIGINT       NOT NULL,
  PRIMARY KEY (`user_id`, `method`, `idempotency_key`),
  INDEX `idx_idempotency_record_expires_ts` (`expires_ts`)
);
