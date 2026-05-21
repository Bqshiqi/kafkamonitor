-- 集群节点信息表（持久化 Broker 节点状态）
CREATE TABLE IF NOT EXISTS broker_node (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    cluster_name VARCHAR(100) NOT NULL COMMENT '集群名称',
    broker_id INT NOT NULL COMMENT 'Broker ID',
    host VARCHAR(200) NOT NULL COMMENT '主机地址',
    port INT NOT NULL COMMENT '端口',
    rack VARCHAR(100) DEFAULT NULL COMMENT '机架信息',
    status VARCHAR(20) NOT NULL DEFAULT 'offline' COMMENT '状态: online/offline',
    is_controller TINYINT(1) DEFAULT 0 COMMENT '是否为控制器',
    last_check_time DATETIME DEFAULT NULL COMMENT '最后探测时间',
    create_time DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    update_time DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    UNIQUE KEY uk_cluster_broker (cluster_name, broker_id),
    INDEX idx_cluster_name (cluster_name),
    INDEX idx_status (status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='集群节点信息表';
