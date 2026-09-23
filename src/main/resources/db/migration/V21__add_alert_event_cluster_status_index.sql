-- 优化「按集群 + 状态」统计告警的查询（集群总览 / 巡检报告）。
-- 原来命中 idx_cluster_name，改为复合索引后可直接覆盖 cluster_name + status 过滤，减少扫描与回表。
ALTER TABLE alert_event ADD INDEX idx_alert_cluster_status (cluster_name, status);
