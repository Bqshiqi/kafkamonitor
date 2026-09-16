-- 告警规则表
CREATE TABLE IF NOT EXISTS alert_rule (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    rule_name VARCHAR(100) NOT NULL COMMENT '规则名称',
    cluster_scope VARCHAR(100) NOT NULL DEFAULT 'ALL' COMMENT '适用集群: ALL 或具体集群名',
    metric_type VARCHAR(50) NOT NULL COMMENT '监控指标类型',
    condition_op VARCHAR(10) NOT NULL DEFAULT 'GT' COMMENT '比较条件 GT/GTE/LT/LTE/EQ',
    threshold DOUBLE NOT NULL COMMENT '阈值',
    severity VARCHAR(20) NOT NULL DEFAULT 'WARNING' COMMENT '严重级别 INFO/WARNING/CRITICAL',
    for_minutes INT DEFAULT 1 COMMENT '持续分钟数',
    channel_ids VARCHAR(500) DEFAULT NULL COMMENT '通知渠道ID列表(逗号分隔)',
    enabled TINYINT(1) DEFAULT 1 COMMENT '是否启用',
    description VARCHAR(500) DEFAULT NULL COMMENT '备注',
    create_time DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    update_time DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    INDEX idx_cluster_scope (cluster_scope),
    INDEX idx_enabled (enabled)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='告警规则表';
