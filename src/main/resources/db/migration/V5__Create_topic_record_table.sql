-- Topic 信息持久化表
CREATE TABLE IF NOT EXISTS topic_record (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    cluster_name VARCHAR(100) NOT NULL COMMENT '集群名称',
    topic_name VARCHAR(300) NOT NULL COMMENT 'Topic名称',
    partition_count INT DEFAULT 0 COMMENT '分区数',
    replication_factor INT DEFAULT 0 COMMENT '副本因子',
    is_internal TINYINT(1) DEFAULT 0 COMMENT '是否内部Topic',
    last_refresh_time DATETIME DEFAULT NULL COMMENT '最后刷新时间',
    create_time DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    update_time DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    UNIQUE KEY uk_cluster_topic (cluster_name, topic_name),
    INDEX idx_cluster_name (cluster_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Topic信息表';
