-- ==================== V19: 消费/生产量统计 ====================

-- 统计范围配置（Topic 白名单；topic_name = '*' 表示统计全部 Topic）
CREATE TABLE IF NOT EXISTS consumer_stat_topic (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    cluster_name VARCHAR(100) NOT NULL COMMENT '集群名称',
    topic_name VARCHAR(200) NOT NULL COMMENT 'Topic名称（* 表示全部Topic）',
    enabled TINYINT(1) NOT NULL DEFAULT 1 COMMENT '是否纳入统计',
    updated_by VARCHAR(50) DEFAULT NULL COMMENT '修改人',
    updated_at DATETIME DEFAULT NULL COMMENT '修改时间',
    UNIQUE KEY uk_consumer_stat_topic (cluster_name, topic_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='消费量统计范围配置';

-- 消费位点基线（按分区，用于计算位点增量）
CREATE TABLE IF NOT EXISTS consumer_offset_baseline (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    cluster_name VARCHAR(100) NOT NULL COMMENT '集群名称',
    topic_name VARCHAR(200) NOT NULL COMMENT 'Topic名称',
    group_id VARCHAR(300) NOT NULL COMMENT '消费者组',
    partition_no INT NOT NULL COMMENT '分区号',
    last_offset BIGINT NOT NULL DEFAULT 0 COMMENT '上一轮 committed offset',
    updated_at DATETIME DEFAULT NULL COMMENT '更新时间',
    UNIQUE KEY uk_consumer_offset_baseline (cluster_name, topic_name, group_id, partition_no)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='消费位点基线';

-- 消费量小时统计（天粒度由小时汇总得出）
CREATE TABLE IF NOT EXISTS consumer_hourly_stat (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    stat_hour DATETIME NOT NULL COMMENT '统计小时（整点对齐）',
    cluster_name VARCHAR(100) NOT NULL COMMENT '集群名称',
    topic_name VARCHAR(200) NOT NULL COMMENT 'Topic名称',
    group_id VARCHAR(300) NOT NULL COMMENT '消费者组',
    msg_count BIGINT NOT NULL DEFAULT 0 COMMENT '消费条数',
    updated_at DATETIME DEFAULT NULL COMMENT '更新时间',
    UNIQUE KEY uk_consumer_hourly_stat (stat_hour, cluster_name, topic_name, group_id),
    INDEX idx_consumer_hourly_query (cluster_name, topic_name, stat_hour)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='消费量小时统计';

-- 生产位点基线（log end offset 之和）
CREATE TABLE IF NOT EXISTS topic_offset_baseline (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    cluster_name VARCHAR(100) NOT NULL COMMENT '集群名称',
    topic_name VARCHAR(200) NOT NULL COMMENT 'Topic名称',
    last_offset BIGINT NOT NULL DEFAULT 0 COMMENT '上一轮 log end offset 之和',
    updated_at DATETIME DEFAULT NULL COMMENT '更新时间',
    UNIQUE KEY uk_topic_offset_baseline (cluster_name, topic_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='生产位点基线';

-- 生产量小时统计
CREATE TABLE IF NOT EXISTS produce_hourly_stat (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    stat_hour DATETIME NOT NULL COMMENT '统计小时（整点对齐）',
    cluster_name VARCHAR(100) NOT NULL COMMENT '集群名称',
    topic_name VARCHAR(200) NOT NULL COMMENT 'Topic名称',
    msg_count BIGINT NOT NULL DEFAULT 0 COMMENT '生产条数',
    active_producers INT NOT NULL DEFAULT 0 COMMENT '活跃生产者数量（辅助指标）',
    updated_at DATETIME DEFAULT NULL COMMENT '更新时间',
    UNIQUE KEY uk_produce_hourly_stat (stat_hour, cluster_name, topic_name),
    INDEX idx_produce_hourly_query (cluster_name, topic_name, stat_hour)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='生产量小时统计';
