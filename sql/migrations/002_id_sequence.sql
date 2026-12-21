-- 第五阶段第一批补充修复：MySQL 全局唯一 ID 序列
-- 替代固定 defaultWorkerID=1 的本地雪花生成器，供 TaskID 及 host/user/hostgroup 主键使用。
-- 初始 next_id 由迁移逻辑根据已有历史数据的最大合法数字 ID 播种，不会重置已有高位值。

CREATE TABLE IF NOT EXISTS `crocodile_id_sequence` (
  `name` VARCHAR(64) NOT NULL,
  `next_id` BIGINT UNSIGNED NOT NULL,
  `updated_at` BIGINT NOT NULL DEFAULT 0,
  PRIMARY KEY (`name`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
