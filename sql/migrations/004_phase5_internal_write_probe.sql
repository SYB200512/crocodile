-- Dedicated internal table used by the Worker authoritative-primary write probe.
-- The probe updates one row inside a transaction and always rolls it back; no
-- business table is touched and the probe value never persists.
CREATE TABLE IF NOT EXISTS `crocodile_internal_probe` (
  `probe_id` VARCHAR(64) NOT NULL,
  `probe_value` BIGINT NOT NULL DEFAULT 0,
  `updated_at` BIGINT NOT NULL DEFAULT 0,
  PRIMARY KEY (`probe_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO `crocodile_internal_probe` (`probe_id`, `probe_value`, `updated_at`)
VALUES ('worker_primary_write', 1, 0)
ON DUPLICATE KEY UPDATE `probe_id` = `probe_id`;
