-- 第五阶段第一批：执行状态机与幂等机制数据持久化基础
-- 设计基线：《第五阶段-任务执行状态机与幂等机制详细设计(9).md》11.4 / 9.2
-- 仅包含 Root / Node / Shard Fence / Task Lock 表；Snapshot 等后续批次实现。
-- 可在已有 crocodile 数据库上重复执行（CREATE TABLE IF NOT EXISTS）。

CREATE TABLE IF NOT EXISTS `crocodile_task_execution` (
  `root_execution_id` VARCHAR(64) NOT NULL,
  `task_id` CHAR(20) NOT NULL,
  `trigger_type` VARCHAR(16) NOT NULL,
  `plan_time_ms` BIGINT NOT NULL DEFAULT 0,
  `request_id` VARCHAR(128) NOT NULL DEFAULT '',
  `idempotency_key` VARBINARY(640) NOT NULL,
  `request_digest` CHAR(64) NOT NULL DEFAULT '',
  `request_digest_version` SMALLINT UNSIGNED NOT NULL DEFAULT 0,
  `snapshot_id` VARCHAR(64) NOT NULL,
  `task_version` BIGINT NOT NULL,
  `cron_fingerprint` VARCHAR(20) NOT NULL DEFAULT '' COMMENT '创建时任务 Cron 指纹（misfire 恢复判定用，空=历史行）',
  `shard_id` INT NOT NULL,
  `status` VARCHAR(16) NOT NULL,
  `concurrency_policy` VARCHAR(16) NOT NULL DEFAULT 'skip',
  `concurrency_decision` VARCHAR(16) NOT NULL DEFAULT 'started',
  `blocking_root_execution_id` VARCHAR(64) NOT NULL DEFAULT '',
  `queue_seq` BIGINT NOT NULL DEFAULT 0,
  `skipped_reason` VARCHAR(255) NOT NULL DEFAULT '',
  `cancel_requested` TINYINT NOT NULL DEFAULT 0,
  `cancel_requested_at` BIGINT NOT NULL DEFAULT 0,
  `cancel_reason` VARCHAR(255) NOT NULL DEFAULT '',
  `retry_kind` VARCHAR(8) NOT NULL DEFAULT '',
  `retry_of_root_execution_id` VARCHAR(64) NOT NULL DEFAULT '',
  `retry_of_node_execution_id` VARCHAR(64) NOT NULL DEFAULT '',
  `retry_reason` VARCHAR(255) NOT NULL DEFAULT '',
  `compensate_of_root_execution_id` VARCHAR(64) NOT NULL DEFAULT '',
  `expected_node_count` INT NOT NULL DEFAULT 0,
  `result_code` INT NOT NULL DEFAULT 0,
  `result_summary` MEDIUMTEXT,
  `last_error` TEXT,
  `created_at` BIGINT NOT NULL,
  `started_at` BIGINT NOT NULL DEFAULT 0,
  `finished_at` BIGINT NOT NULL DEFAULT 0,
  `updated_at` BIGINT NOT NULL,
  PRIMARY KEY (`root_execution_id`),
  UNIQUE KEY `uk_root_idempotency` (`idempotency_key`),
  KEY `idx_root_status` (`task_id`, `status`),
  KEY `idx_root_request` (`task_id`, `trigger_type`, `request_id`),
  KEY `idx_root_shard_status` (`shard_id`, `status`, `updated_at`),
  KEY `idx_root_retry_of` (`retry_of_root_execution_id`),
  KEY `idx_root_retry_node` (`retry_of_node_execution_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS `crocodile_node_execution` (
  `node_execution_id` VARCHAR(64) NOT NULL,
  `root_execution_id` VARCHAR(64) NOT NULL,
  `node_path` VARCHAR(255) NOT NULL,
  `node_retry_seq` INT NOT NULL DEFAULT 0,
  `snapshot_id` VARCHAR(64) NOT NULL,
  `task_id` CHAR(20) NOT NULL,
  `role` VARCHAR(16) NOT NULL,
  `shard_id` INT NOT NULL,
  `status` VARCHAR(16) NOT NULL,
  `dispatch_attempt` INT NOT NULL DEFAULT 0,
  `dispatch_uncertain` TINYINT NOT NULL DEFAULT 0,
  `execution_token` BIGINT UNSIGNED NOT NULL DEFAULT 0,
  `owner` VARCHAR(128) NOT NULL DEFAULT '',
  `worker_id` VARCHAR(256) NOT NULL DEFAULT '',
  `worker_run_id` VARCHAR(128) NOT NULL DEFAULT '',
  `lease_expire_at` BIGINT NOT NULL DEFAULT 0,
  `cancel_requested` TINYINT NOT NULL DEFAULT 0,
  `cancel_requested_at` BIGINT NOT NULL DEFAULT 0,
  `cancel_reason` VARCHAR(255) NOT NULL DEFAULT '',
  `result_code` INT NOT NULL DEFAULT 0,
  `result_summary` MEDIUMTEXT,
  `output_ref` VARCHAR(512) NOT NULL DEFAULT '',
  `last_error` TEXT,
  `retry_of_node_execution_id` VARCHAR(64) NOT NULL DEFAULT '',
  `created_at` BIGINT NOT NULL,
  `dispatched_at` BIGINT NOT NULL DEFAULT 0,
  `started_at` BIGINT NOT NULL DEFAULT 0,
  `finished_at` BIGINT NOT NULL DEFAULT 0,
  `updated_at` BIGINT NOT NULL,
  PRIMARY KEY (`node_execution_id`),
  UNIQUE KEY `uk_node_path` (`root_execution_id`, `node_path`, `node_retry_seq`),
  KEY `idx_node_root_status` (`root_execution_id`, `status`),
  KEY `idx_node_lease` (`status`, `lease_expire_at`),
  KEY `idx_node_worker_status` (`worker_id`, `status`),
  KEY `idx_node_task` (`task_id`, `created_at`),
  KEY `idx_node_retry_of` (`retry_of_node_execution_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS `crocodile_shard_fence` (
  `shard_id` INT NOT NULL,
  `current_token` BIGINT UNSIGNED NOT NULL DEFAULT 0,
  `owner_node_id` VARCHAR(128) NOT NULL DEFAULT '',
  `owner_instance` VARCHAR(128) NOT NULL DEFAULT '',
  `activated_at` BIGINT NOT NULL DEFAULT 0,
  `updated_at` BIGINT NOT NULL,
  PRIMARY KEY (`shard_id`)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS `crocodile_task_lock` (
  `task_id` CHAR(20) NOT NULL,
  `updated_at` BIGINT NOT NULL,
  PRIMARY KEY (`task_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
