-- Kafka监控系统数据库表结构
-- MySQL数据库初始化脚本
-- 字符集: utf8mb4
-- 引擎: InnoDB

-- 创建数据库（如果需要）
-- CREATE DATABASE IF NOT EXISTS kafka_monitor DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

-- 使用数据库
-- USE kafka_monitor;

-- 创建Kafka集群配置表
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
    remark VARCHAR(500) DEFAULT NULL COMMENT '备注说明',
    create_time DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    update_time DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
    INDEX idx_cluster_name (cluster_name),
    INDEX idx_enabled (enabled)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Kafka集群配置表';

-- 插入示例数据（可选）
INSERT INTO kafka_cluster (cluster_name, bootstrap_servers, security_protocol, enabled, remark) 
VALUES ('docker-kafka', 'localhost:9092', 'PLAINTEXT', 1, 'Docker Compose Kafka集群')
ON DUPLICATE KEY UPDATE cluster_name = cluster_name;

INSERT INTO kafka_cluster (cluster_name, bootstrap_servers, security_protocol, enabled, remark) 
VALUES ('default', 'localhost:9092', 'PLAINTEXT', 1, '默认开发环境Kafka集群')
ON DUPLICATE KEY UPDATE cluster_name = cluster_name;

-- ==================== 用户表 ====================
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

-- 插入默认管理员(密码: admin)
INSERT INTO sys_user (username, password, nickname, enabled) 
VALUES ('admin', '$2a$10$N9qo8uLOickgx2ZMRZoMyeIjZAgcfl7p92ldGxad68LJZdL17lhWy', '管理员', 1)
ON DUPLICATE KEY UPDATE username = username;
