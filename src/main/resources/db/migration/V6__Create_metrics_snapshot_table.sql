-- 监控指标快照表（时间序列）
CREATE TABLE IF NOT EXISTS metrics_snapshot (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    cluster_name VARCHAR(100) NOT NULL COMMENT '集群名称',
    metric_type VARCHAR(50) NOT NULL COMMENT '指标类型: consumer_lag/consumer_lag_total/topic_msg_rate/group_msg_rate/rebalance_count/disk_usage/isr_ratio 等（权威清单见 MetricsCatalog）',
    metric_key VARCHAR(300) NOT NULL COMMENT '维度键: broker-0/group-xxx/topic-xxx',
    metric_value DOUBLE NOT NULL COMMENT '指标值',
    recorded_at DATETIME NOT NULL COMMENT '采集时间',
    create_time DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    INDEX idx_metrics_time (cluster_name, metric_type, recorded_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='监控指标快照表';
