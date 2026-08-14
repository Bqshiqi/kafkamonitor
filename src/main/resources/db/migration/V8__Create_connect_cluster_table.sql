-- =====================================================
-- V8: 创建 connect_cluster 表
-- 支持一个 Kafka 集群关联多个 Kafka Connect 实例
-- =====================================================
CREATE TABLE IF NOT EXISTS connect_cluster (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    cluster_name VARCHAR(100) NOT NULL COMMENT '所属Kafka集群名称',
    connect_name VARCHAR(100) NOT NULL COMMENT 'Connect实例名称（唯一）',
    connect_url VARCHAR(500) NOT NULL COMMENT 'Connect REST API 地址',
    enabled TINYINT(1) DEFAULT 1 COMMENT '是否启用: 1-启用, 0-禁用',
    remark VARCHAR(500) DEFAULT NULL COMMENT '备注说明',
    create_time DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    update_time DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    UNIQUE KEY uk_connect_name (connect_name),
    INDEX idx_connect_cluster_name (cluster_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Kafka Connect 集群实例表';
