-- ==================== V25: 预置常用告警规则 ====================
-- 仅在不存在同名规则时插入，避免覆盖用户已调整的规则或重复执行。
-- 预置规则默认启用、通知渠道为 ALL（全部启用渠道），可按实际环境在「告警中心」调整阈值或停用。
INSERT INTO alert_rule
    (rule_name, cluster_scope, metric_type, condition_op, threshold, severity,
     for_minutes, channel_ids, enabled, suppress_related, description)
SELECT t.rule_name, t.cluster_scope, t.metric_type, t.condition_op, t.threshold, t.severity,
       t.for_minutes, t.channel_ids, t.enabled, t.suppress_related, t.description
  FROM (
        SELECT '集群存在离线分区' AS rule_name, 'ALL' AS cluster_scope, 'OFFLINE_PARTITIONS' AS metric_type,
               'GT' AS condition_op, 0 AS threshold, 'CRITICAL' AS severity, 1 AS for_minutes,
               'ALL' AS channel_ids, 1 AS enabled, 1 AS suppress_related,
               '存在离线分区，通常由 Broker 不可用引起；触发时抑制同集群其它告警通知' AS description
        UNION ALL
        SELECT 'Broker 离线', 'ALL', 'BROKER_OFFLINE_COUNT', 'GT', 0, 'CRITICAL', 1, 'ALL', 1, 1,
               'Broker 节点离线；触发时抑制同集群其它告警通知'
        UNION ALL
        SELECT '副本不足分区', 'ALL', 'UNDER_REPLICATED_PARTITIONS', 'GT', 0, 'WARNING', 5, 'ALL', 1, 0,
               '持续 5 分钟仍有副本不足，排除扩分区后的瞬时同步'
        UNION ALL
        SELECT '消费总积压过高', 'ALL', 'CONSUMER_LAG_TOTAL', 'GT', 100000, 'WARNING', 10, 'ALL', 1, 0,
               '集群消费者组总积压超过 10 万条并持续 10 分钟'
        UNION ALL
        SELECT '消费量骤降', 'ALL', 'CONSUMPTION_DROP', 'GTE', 50, 'WARNING', 10, 'ALL', 1, 0,
               '最近完整小时消费量较前 6 小时均值下降 50% 以上'
        UNION ALL
        SELECT '请求延迟过高', 'ALL', 'PERF_LATENCY_AVG', 'GT', 500, 'WARNING', 5, 'ALL', 1, 0,
               '平均请求延迟超过 500ms 并持续 5 分钟'
        UNION ALL
        SELECT '长时间重平衡', 'ALL', 'REBALANCE_ACTIVE', 'GT', 0, 'WARNING', 10, 'ALL', 1, 0,
               '重平衡持续 10 分钟以上未结束，可能存在消费者频繁上下线'
       ) t
 WHERE NOT EXISTS (SELECT 1 FROM alert_rule r WHERE r.rule_name = t.rule_name);
