-- ==================== V15: 操作审计日志 ====================
CREATE TABLE IF NOT EXISTS audit_log (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    user_id BIGINT DEFAULT NULL COMMENT '操作用户ID',
    username VARCHAR(50) DEFAULT NULL COMMENT '操作用户名',
    action VARCHAR(50) NOT NULL COMMENT '动作编码(TOPIC_DELETE/OFFSET_RESET/LOGIN_SUCCESS...)',
    resource_type VARCHAR(30) DEFAULT NULL COMMENT '资源类型(TOPIC/CONSUMER_GROUP/PARTITION/CLUSTER/USER/ROLE/ALERT)',
    resource_key VARCHAR(200) DEFAULT NULL COMMENT '资源标识(Topic名/组名/集群名等)',
    cluster_name VARCHAR(100) DEFAULT NULL COMMENT '所属集群',
    detail VARCHAR(2000) DEFAULT NULL COMMENT '参数摘要(敏感信息已脱敏)',
    result VARCHAR(10) NOT NULL DEFAULT 'SUCCESS' COMMENT '结果: SUCCESS/FAIL',
    error_msg VARCHAR(500) DEFAULT NULL COMMENT '失败原因',
    client_ip VARCHAR(64) DEFAULT NULL COMMENT '客户端IP',
    user_agent VARCHAR(300) DEFAULT NULL COMMENT 'User-Agent',
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '记录时间',
    INDEX idx_audit_user (username),
    INDEX idx_audit_action (action),
    INDEX idx_audit_cluster (cluster_name),
    INDEX idx_audit_created (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='操作审计日志';
