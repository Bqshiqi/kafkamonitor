-- =====================================================
-- Kafka Monitor 数据库初始化脚本
-- MySQL 8.0+
-- 字符集: utf8mb4 / 引擎: InnoDB
-- =====================================================

-- 创建数据库（如需手动执行）
-- CREATE DATABASE IF NOT EXISTS kafka_monitor DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
-- USE kafka_monitor;

-- ==================== V1: Kafka集群配置表 ====================
CREATE TABLE IF NOT EXISTS kafka_cluster (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    cluster_name VARCHAR(100) NOT NULL UNIQUE COMMENT '集群名称',
    bootstrap_servers VARCHAR(500) NOT NULL COMMENT 'Kafka Broker地址',
    security_protocol VARCHAR(50) DEFAULT 'PLAINTEXT' COMMENT '安全协议: PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL',
    sasl_mechanism VARCHAR(50) DEFAULT NULL COMMENT 'SASL认证机制: PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, GSSAPI',
    sasl_jaas_config TEXT DEFAULT NULL COMMENT 'SASL JAAS配置',
    ssl_truststore_location VARCHAR(500) DEFAULT NULL COMMENT 'SSL Truststore路径',
    ssl_truststore_password VARCHAR(500) DEFAULT NULL COMMENT 'SSL Truststore密码',
    ssl_keystore_location VARCHAR(500) DEFAULT NULL COMMENT 'SSL Keystore路径',
    ssl_keystore_password VARCHAR(500) DEFAULT NULL COMMENT 'SSL Keystore密码',
    ssl_key_password VARCHAR(500) DEFAULT NULL COMMENT 'SSL Key密码',
    enabled TINYINT(1) DEFAULT 1 COMMENT '是否启用: 1-启用, 0-禁用',
    connect_url VARCHAR(500) DEFAULT NULL COMMENT 'Kafka Connect REST API 地址（如 http://127.0.0.1:8083）',
    remark VARCHAR(500) DEFAULT NULL COMMENT '备注说明',
    create_time DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    update_time DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    INDEX idx_cluster_name (cluster_name),
    INDEX idx_enabled (enabled)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Kafka集群配置表';

-- 示例集群数据
INSERT INTO kafka_cluster (cluster_name, bootstrap_servers, security_protocol, enabled, remark) 
VALUES ('docker-kafka', 'localhost:9092', 'PLAINTEXT', 1, 'Docker Compose Kafka集群')
ON DUPLICATE KEY UPDATE cluster_name = cluster_name;

INSERT INTO kafka_cluster (cluster_name, bootstrap_servers, security_protocol, enabled, remark) 
VALUES ('default', 'localhost:9092', 'PLAINTEXT', 1, '默认开发环境Kafka集群')
ON DUPLICATE KEY UPDATE cluster_name = cluster_name;

-- ==================== V2: 系统用户表 ====================
CREATE TABLE IF NOT EXISTS sys_user (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    username VARCHAR(50) NOT NULL UNIQUE COMMENT '用户名',
    password VARCHAR(200) NOT NULL COMMENT '密码(BCrypt加密)',
    nickname VARCHAR(100) DEFAULT NULL COMMENT '昵称',
    enabled TINYINT(1) DEFAULT 1 COMMENT '是否启用: 1-启用, 0-禁用',
    create_time DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    update_time DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    INDEX idx_username (username)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='系统用户表';

-- 默认管理员(密码: admin, BCrypt加密)
INSERT INTO sys_user (username, password, nickname, enabled) 
VALUES ('admin', '$2a$10$N9qo8uLOickgx2ZMRZoMyeIjZAgcfl7p92ldGxad68LJZdL17lhWy', '管理员', 1)
ON DUPLICATE KEY UPDATE username = username;

-- ==================== V3: Spring Session 表 ====================
CREATE TABLE IF NOT EXISTS SPRING_SESSION (
    PRIMARY_ID CHAR(36) NOT NULL PRIMARY KEY,
    SESSION_ID CHAR(36) NOT NULL,
    CREATION_TIME BIGINT NOT NULL,
    LAST_ACCESS_TIME BIGINT NOT NULL,
    MAX_INACTIVE_INTERVAL INT NOT NULL,
    EXPIRY_TIME BIGINT NOT NULL,
    PRINCIPAL_NAME VARCHAR(100) DEFAULT NULL,
    INDEX SPRING_SESSION_IX1 (SESSION_ID),
    INDEX SPRING_SESSION_IX2 (EXPIRY_TIME),
    INDEX SPRING_SESSION_IX3 (PRINCIPAL_NAME)
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC;

CREATE TABLE IF NOT EXISTS SPRING_SESSION_ATTRIBUTES (
    SESSION_PRIMARY_ID CHAR(36) NOT NULL,
    ATTRIBUTE_NAME VARCHAR(200) NOT NULL,
    ATTRIBUTE_BYTES BLOB NOT NULL,
    PRIMARY KEY (SESSION_PRIMARY_ID, ATTRIBUTE_NAME),
    INDEX SPRING_SESSION_ATTRIBUTES_IX1 (SESSION_PRIMARY_ID),
    CONSTRAINT SPRING_SESSION_ATTRIBUTES_FK FOREIGN KEY (SESSION_PRIMARY_ID)
        REFERENCES SPRING_SESSION(PRIMARY_ID) ON DELETE CASCADE
) ENGINE=InnoDB ROW_FORMAT=DYNAMIC;

-- ==================== V4: 集群节点信息表 ====================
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

-- ==================== V5: Topic信息表 ====================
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

-- ==================== V6: 监控指标快照表 ====================
CREATE TABLE IF NOT EXISTS metrics_snapshot (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    cluster_name VARCHAR(100) NOT NULL COMMENT '集群名称',
    metric_type VARCHAR(50) NOT NULL COMMENT '指标类型: broker_active/consumer_lag/disk_usage/rebalance_count/online_count',
    metric_key VARCHAR(300) NOT NULL COMMENT '维度键: broker-0/group-xxx/topic-xxx',
    metric_value DOUBLE NOT NULL COMMENT '指标值',
    recorded_at DATETIME NOT NULL COMMENT '采集时间',
    create_time DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    INDEX idx_metrics_time (cluster_name, metric_type, recorded_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='监控指标快照表';

-- ==================== V8: Kafka Connect 实例表 ====================
CREATE TABLE IF NOT EXISTS connect_cluster (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    cluster_name VARCHAR(100) NOT NULL COMMENT '所属Kafka集群名称',
    connect_name VARCHAR(100) NOT NULL COMMENT 'Connect实例名称（唯一）',
    connect_url VARCHAR(500) NOT NULL COMMENT 'Connect REST API 地址',
    enabled TINYINT(1) DEFAULT 1 COMMENT '是否启用: 1-启用, 0-禁用',
    remark VARCHAR(500) DEFAULT NULL COMMENT '备注说明',
    create_time DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    update_time DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    UNIQUE KEY uk_cluster_connect_name (cluster_name, connect_name),
    INDEX idx_connect_cluster_name (cluster_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Kafka Connect 集群实例表';
