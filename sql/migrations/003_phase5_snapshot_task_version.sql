-- 第五阶段第二批：任务定义快照表。
-- config_json 保存创建时冻结的完整一层任务树配置（MEDIUMBLOB，不做任何更新）；
-- node_versions_json 记录每个节点 task_id 对应的任务定义版本；
-- source_snapshot_id 用于整树重试复用原快照（普通 Root 为空字符串）。
-- crocodile_task.version 列由 Go 迁移逻辑幂等补充（MySQL 5.7/8 通用的 ADD COLUMN IF NOT EXISTS 不可用）。
CREATE TABLE IF NOT EXISTS `crocodile_execution_snapshot` (
	`snapshot_id` VARCHAR(64) NOT NULL COMMENT "快照ID UUIDv4",
	`root_execution_id` VARCHAR(64) NOT NULL COMMENT "所属 RootExecutionID",
	`task_id` CHAR(20) NOT NULL COMMENT "根任务ID",
	`task_version` BIGINT NOT NULL COMMENT "创建时根任务版本",
	`node_versions_json` JSON NOT NULL COMMENT "节点 task_id -> 任务定义版本",
	`config_json` MEDIUMBLOB NOT NULL COMMENT "完整任务树配置 JSON，不可变",
	`source_snapshot_id` VARCHAR(64) NOT NULL DEFAULT '' COMMENT "复用的源快照ID",
	`created_at` BIGINT NOT NULL COMMENT "创建时间 Unix 秒",
	PRIMARY KEY (`snapshot_id`),
	UNIQUE KEY `uk_snapshot_root` (`root_execution_id`),
	KEY `idx_snapshot_source` (`source_snapshot_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
