-- 告警通知渠道配置表
CREATE TABLE IF NOT EXISTS alert_notification_config (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    channel_type VARCHAR(20) NOT NULL COMMENT '渠道类型 WEBHOOK/EMAIL',
    name VARCHAR(100) NOT NULL COMMENT '渠道名称',
    enabled TINYINT(1) DEFAULT 1 COMMENT '是否启用',
    config_json TEXT COMMENT '配置JSON',
    create_time DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    update_time DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    INDEX idx_channel_type (channel_type),
    INDEX idx_enabled (enabled)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='告警通知渠道配置表';
