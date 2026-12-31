CREATE DATABASE lightmq;

Use lightmq;

CREATE TABLE `event` (
    `event_id` CHAR(64) PRIMARY KEY COMMENT '事件ID',
    `queue_id` BIGINT UNSIGNED NOT NULL COMMENT '队列ID',
    `group_name` VARCHAR(32) NOT NULL COMMENT '事件组名',
    `seq` BIGINT UNSIGNED NOT NULL COMMENT '组内序号',
    `end` BOOLEAN NOT NULL COMMENT '是否为截止事件',
    `payload` BLOB NOT NULL COMMENT '负载',
    UNIQUE KEY `uk_event_group_seq` (`queue_id`, `group_name`, `seq`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='事件表';

CREATE TABLE `group_state` (
    `queue_id` BIGINT UNSIGNED NOT NULL COMMENT '队列ID',
    `group_name` VARCHAR(32) NOT NULL COMMENT '事件组名',
    `amount` BIGINT UNSIGNED NOT NULL COMMENT '事件数量',
    `state` VARCHAR(16) NOT NULL COMMENT '状态',
    `retry` BIGINT UNSIGNED NOT NULL DEFAULT 0 COMMENT '已重试次数',
    `end` BOOLEAN NOT NULL COMMENT '是否已截止',
    `end_seq` BIGINT UNSIGNED NOT NULL DEFAULT 0 COMMENT '截止事件组内序号',
    `update_at` DATETIME(3) NOT NULL COMMENT '更新时间',
    UNIQUE KEY `uk_event_group_id` (`queue_id`, `group_name`),
    KEY `idx_queue_state` (`queue_id`, `state`),
    CONSTRAINT chk_state CHECK (state IN ('Pending', 'Processing', 'Success', 'Failed', 'Dead'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='事件组状态表';

CREATE TABLE `event_timeout` (
    `queue_id` BIGINT UNSIGNED NOT NULL COMMENT '队列ID',
    `group_name` VARCHAR(32) NOT NULL COMMENT '事件组名',
    `seq` BIGINT UNSIGNED NOT NULL COMMENT '组内序号',
    `timeout` DATETIME(3) NOT NULL COMMENT '超时时间',
    UNIQUE KEY `uk_timeout_group_seq` (`queue_id`, `group_name`, `seq`),
    KEY `idx_timeout` (`timeout`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='事件组超时表';