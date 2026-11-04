-- ==================== V26: 新增巡检项默认配置 ====================
-- 新增 6 个巡检项：连接数、分区重分配、unclean 选举、近期重平衡、IO 等待、连接创建速率。
-- 说明：巡检项目录以内置定义（InspectionConfigService.DEFAULTS）为准，
--       本脚本仅写入默认阈值/级别/建议，页面可继续覆盖修改。

INSERT INTO inspection_item_config
    (item_code, item_name, category, category_name, enabled, severity, weight, threshold_config, suggestion) VALUES
    ('CLUSTER_CONN_COUNT',       '集群连接数',                       'CLUSTER', '集群与 Broker', 1, '警告', 1, '{"dir":"upper","pass":1000,"warn":3000,"failEnabled":true}',  '排查异常客户端连接泄漏与客户端重复创建'),
    ('CLUSTER_REASSIGNMENT_ACTIVE','重分配中的分区数',                'CLUSTER', '集群与 Broker', 1, '警告', 1, '{"dir":"upper","pass":0,"warn":10,"failEnabled":false}',      '等待分区重分配完成，期间不要叠加新的迁移任务'),
    ('TOPIC_UNCLEAN_LEADER',     '开启 unclean 选举的 Topic 数',      'TOPIC',   'Topic 与副本',  1, '严重', 1, '{"dir":"upper","pass":0,"warn":0,"failEnabled":true}',       '关闭 unclean.leader.election.enable，避免 ISR 不足时选出落后副本导致静默丢消息'),
    ('GROUP_REBALANCE_RECENT',   '近 6 小时出现重平衡的消费组数',     'GROUP',   '消费组与积压',  1, '警告', 1, '{"dir":"upper","pass":0,"warn":3,"failEnabled":false}',      '排查消费者实例是否频繁启停、会话超时或长时间 GC 停顿'),
    ('PERF_IO_WAIT',             'IO 等待比例',                       'PERF',    '性能与稳定性',  1, '警告', 1, '{"dir":"upper","pass":30,"warn":60,"failEnabled":true}',     '关注磁盘 IO 瓶颈，排查大流量写入或磁盘老化'),
    ('PERF_CONN_RATE',           '连接创建速率',                      'PERF',    '性能与稳定性',  1, '警告', 1, '{"dir":"upper","pass":50,"warn":200,"failEnabled":true}',    '频繁建连多为客户端未复用连接，或 Broker 侧超时主动断开')
ON DUPLICATE KEY UPDATE item_code = item_code;
