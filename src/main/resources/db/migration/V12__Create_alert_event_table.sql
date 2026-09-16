-- 告警事件表
CREATE TABLE IF NOT EXISTS alert_event (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    rule_id BIGINT DEFAULT NULL COMMENT '关联规则ID',
    rule_name VARCHAR(100) DEFAULT NULL COMMENT '规则名称',
    cluster_name VARCHAR(100) DEFAULT NULL COMMENT '集群名称',
    metric_type VARCHAR(50) DEFAULT NULL COMMENT '指标类型',
    severity VARCHAR(20) DEFAULT NULL COMMENT '严重级别',
    condition_op VARCHAR(10) DEFAULT NULL COMMENT '比较条件',
    metric_value DOUBLE NOT NULL COMMENT '触发时指标值',
    threshold DOUBLE NOT NULL COMMENT '阈值',
    message TEXT COMMENT '告警详情',
    status VARCHAR(20) NOT NULL DEFAULT 'FIRING' COMMENT '状态 FIRING/RESOLVED',
    notified_channels TEXT COMMENT '已通知渠道',
    first_fired_at DATETIME DEFAULT NULL COMMENT '首次触发时间',
    last_fired_at DATETIME DEFAULT NULL COMMENT '最近触发时间',
    resolved_at DATETIME DEFAULT NULL COMMENT '恢复时间',
    create_time DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    update_time DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    INDEX idx_status (status),
    INDEX idx_cluster_name (cluster_name),
    INDEX idx_rule_id (rule_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='告警事件表';
