-- ==================== V27: 查询与保留期清理索引 ====================

-- 告警事件列表：按「状态 + 最近触发时间」倒序分页
-- 原表只有 idx_status 单列索引，带排序的分页仍需 filesort；该组合索引可同时满足过滤与排序
ALTER TABLE alert_event ADD INDEX idx_alert_status_last_fired (status, last_fired_at);

-- 指标保留期清理：按 recorded_at 单列范围删除
-- 复合索引 idx_metrics_time(cluster_name, metric_type, recorded_at) 无法覆盖只按时间过滤的条件
ALTER TABLE metrics_snapshot ADD INDEX idx_metrics_recorded_at (recorded_at);
