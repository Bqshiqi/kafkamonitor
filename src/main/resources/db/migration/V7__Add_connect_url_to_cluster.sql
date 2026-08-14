-- =====================================================
-- V7: 为 kafka_cluster 表新增 connect_url 字段
-- 用于配置 Kafka Connect REST API 地址
-- =====================================================
ALTER TABLE kafka_cluster
    ADD COLUMN connect_url VARCHAR(500) DEFAULT NULL COMMENT 'Kafka Connect REST API 地址（如 http://127.0.0.1:8083）' AFTER enabled;
