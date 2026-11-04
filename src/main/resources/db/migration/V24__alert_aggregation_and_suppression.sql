-- 告警聚合与抑制：规则增加抑制开关；事件增加聚合键、目标维度与计数
ALTER TABLE alert_rule
    ADD COLUMN suppress_related TINYINT(1) NOT NULL DEFAULT 0 COMMENT '本规则触发时是否抑制同集群其它告警通知' AFTER silence_reason;

ALTER TABLE alert_event
    ADD COLUMN agg_key VARCHAR(320) NULL COMMENT '聚合键：规则|集群|Topic|消费组' AFTER metric_type,
    ADD COLUMN topic_name VARCHAR(200) NULL COMMENT '目标 Topic（消费骤降等指标）' AFTER agg_key,
    ADD COLUMN group_id VARCHAR(200) NULL COMMENT '目标消费组' AFTER topic_name,
    ADD COLUMN occurrence_count INT NOT NULL DEFAULT 1 COMMENT '聚合命中次数' AFTER read_flag,
    ADD COLUMN suppressed TINYINT(1) NOT NULL DEFAULT 0 COMMENT '当前是否被抑制通知' AFTER occurrence_count,
    ADD COLUMN suppressed_count INT NOT NULL DEFAULT 0 COMMENT '累计被抑制次数' AFTER suppressed;

-- 旧事件回填聚合键（无 Topic/组维度）
UPDATE alert_event
   SET agg_key = CONCAT(COALESCE(rule_id, 0), '|', COALESCE(cluster_name, ''), '||')
 WHERE agg_key IS NULL;

CREATE INDEX idx_alert_event_agg ON alert_event (agg_key, status);
