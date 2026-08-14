-- =====================================================
-- V9: 调整 connect_cluster 表的连接器名称唯一约束
-- 同一 Kafka 集群下 connect_name 唯一，但跨集群允许重名
-- （如不同节点部署相同名称的 connect）
-- =====================================================

-- 删除全局唯一索引
ALTER TABLE connect_cluster DROP INDEX uk_connect_name;

-- 新增组合唯一索引（同一 cluster_name 下 connect_name 唯一）
ALTER TABLE connect_cluster
    ADD UNIQUE KEY uk_cluster_connect_name (cluster_name, connect_name);
