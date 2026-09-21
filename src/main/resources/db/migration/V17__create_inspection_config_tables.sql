-- ==================== V17: 巡检配置（巡检项阈值 + 定时设置） ====================

-- 巡检项配置表（阈值/启用/严重级别可页面配置；权重为系统固定值）
CREATE TABLE IF NOT EXISTS inspection_item_config (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    item_code VARCHAR(64) NOT NULL COMMENT '巡检项编码',
    item_name VARCHAR(100) DEFAULT NULL COMMENT '巡检项名称',
    category VARCHAR(50) DEFAULT NULL COMMENT '维度编码: CLUSTER/TOPIC/GROUP/PERF',
    category_name VARCHAR(50) DEFAULT NULL COMMENT '维度名称',
    enabled TINYINT(1) NOT NULL DEFAULT 1 COMMENT '是否启用',
    severity VARCHAR(20) DEFAULT NULL COMMENT '严重级别: 严重/警告/提示',
    weight DECIMAL(5,2) NOT NULL DEFAULT 1.00 COMMENT '权重(系统固定值，页面不可改)',
    threshold_config JSON DEFAULT NULL COMMENT '分级阈值 {"dir":"upper|lower|none","pass":0,"warn":10,"failEnabled":true}',
    suggestion VARCHAR(500) DEFAULT NULL COMMENT '处置建议',
    updated_by VARCHAR(50) DEFAULT NULL COMMENT '修改人',
    updated_at DATETIME DEFAULT NULL COMMENT '修改时间',
    UNIQUE KEY uk_inspection_item_code (item_code)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='巡检项配置表';

-- 巡检设置表（键值，用于定时巡检等运行期配置）
CREATE TABLE IF NOT EXISTS inspection_setting (
    setting_key VARCHAR(64) NOT NULL COMMENT '设置项',
    setting_value VARCHAR(255) DEFAULT NULL COMMENT '设置值',
    updated_by VARCHAR(50) DEFAULT NULL COMMENT '修改人',
    updated_at DATETIME DEFAULT NULL COMMENT '修改时间',
    PRIMARY KEY (setting_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='巡检设置表';

-- 默认设置：定时巡检默认关闭
INSERT INTO inspection_setting (setting_key, setting_value) VALUES
    ('schedule.enabled', 'false'),
    ('schedule.cron', '0 0 8 * * ?')
ON DUPLICATE KEY UPDATE setting_key = setting_key;

-- 默认巡检项配置（dir: upper=越小越好 / lower=越大越好 / none=系统直接判定）
INSERT INTO inspection_item_config
    (item_code, item_name, category, category_name, enabled, severity, weight, threshold_config, suggestion) VALUES
    ('CLUSTER_BROKER_ONLINE',    'Broker 在线率',                  'CLUSTER', '集群与 Broker', 1, '严重', 1, '{"dir":"lower","pass":100,"warn":80,"failEnabled":true}',  '检查离线 Broker 的进程状态与网络连通性'),
    ('CLUSTER_CONTROLLER',       'Active Controller',              'CLUSTER', '集群与 Broker', 1, '严重', 1, '{"dir":"none"}',                                           '检查 Broker 状态与元数据服务（ZK / KRaft）'),
    ('CLUSTER_ID',               '集群 ID 一致性',                 'CLUSTER', '集群与 Broker', 1, '严重', 1, '{"dir":"none"}',                                           '检查 Broker 元数据一致性'),
    ('CLUSTER_UNDER_REPLICATED', '副本不足分区数',                 'CLUSTER', '集群与 Broker', 1, '警告', 1, '{"dir":"upper","pass":0,"warn":10,"failEnabled":true}',   '检查副本同步情况与 Broker 负载'),
    ('CLUSTER_OFFLINE_PARTITION','离线分区数',                     'CLUSTER', '集群与 Broker', 1, '严重', 1, '{"dir":"upper","pass":0,"warn":0,"failEnabled":true}',    '紧急处理：检查对应 Topic 的 Leader 与副本所在 Broker'),
    ('CLUSTER_ISR_RATIO',        'ISR 比例',                       'CLUSTER', '集群与 Broker', 1, '警告', 1, '{"dir":"lower","pass":99,"warn":95,"failEnabled":true}',  '关注 ISR 收缩，排查慢副本与网络抖动'),
    ('CLUSTER_DISK_USAGE',       '磁盘使用率',                     'CLUSTER', '集群与 Broker', 1, '警告', 1, '{"dir":"upper","pass":80,"warn":90,"failEnabled":true}',  '关注 Broker 磁盘容量，必要时清理或扩容'),
    ('CLUSTER_ACTIVE_ALERTS',    '活跃告警事件数',                 'CLUSTER', '集群与 Broker', 1, '警告', 1, '{"dir":"upper","pass":0,"warn":3,"failEnabled":true}',    '前往告警中心查看并处理'),
    ('TOPIC_SINGLE_REPLICA',     '单副本 Topic 数量',              'TOPIC',   'Topic 与副本',  1, '警告', 1, '{"dir":"upper","pass":0,"warn":5,"failEnabled":true}',    '建议将关键 Topic 副本因子调整为 ≥2'),
    ('TOPIC_RF_LT_MIN_ISR',      'RF < min.insync.replicas 的 Topic','TOPIC','Topic 与副本',  1, '严重', 1, '{"dir":"upper","pass":0,"warn":0,"failEnabled":true}',    '提高副本因子或下调 min.insync.replicas'),
    ('TOPIC_INTERNAL_HEALTH',    '内部 Topic 健康',                'TOPIC',   'Topic 与副本',  1, '警告', 1, '{"dir":"upper","pass":0,"warn":0,"failEnabled":false}',   '内部 Topic 异常会影响消费位点，建议优先处理'),
    ('TOPIC_NO_TRAFFIC',         '无流量 Topic 数量',              'TOPIC',   'Topic 与副本',  1, '提示', 1, '{"dir":"upper","pass":0,"warn":0,"failEnabled":false}',   '确认是否为废弃 Topic，可考虑清理'),
    ('TOPIC_PARTITION_BALANCE',  '分区分布均衡性',                 'TOPIC',   'Topic 与副本',  1, '提示', 1, '{"dir":"upper","pass":20,"warn":50,"failEnabled":true}',  '可通过分区重分配工具均衡 Leader 分布'),
    ('GROUP_TOTAL_LAG',          '消费组总积压量',                 'GROUP',   '消费组与积压',  1, '警告', 1, '{"dir":"upper","pass":0,"warn":10000,"failEnabled":true}','关注积压趋势，必要时扩容消费者'),
    ('GROUP_TOP_LAG',            '单组最大积压量',                 'GROUP',   '消费组与积压',  1, '警告', 1, '{"dir":"upper","pass":1000,"warn":10000,"failEnabled":true}','检查该消费组的消费能力与业务处理耗时'),
    ('GROUP_REBALANCE_ACTIVE',   '非 Stable 状态消费组数',         'GROUP',   '消费组与积压',  1, '警告', 1, '{"dir":"upper","pass":0,"warn":0,"failEnabled":false}',   '排查是否存在频繁重平衡或消费者异常退出'),
    ('GROUP_NO_CONSUMER_LAG',    '无消费者但有积压的组数',         'GROUP',   '消费组与积压',  1, '严重', 1, '{"dir":"upper","pass":0,"warn":0,"failEnabled":true}',    '确认消费者是否下线，必要时恢复消费者实例'),
    ('GROUP_CONSUME_SLOW',       '消费速率是否落后于生产',         'GROUP',   '消费组与积压',  1, '警告', 1, '{"dir":"lower","pass":50,"warn":20,"failEnabled":true}',  '关注消费滞后，必要时扩容消费者提升吞吐'),
    ('PERF_REQUEST_LATENCY_AVG', '请求平均延迟',                   'PERF',    '性能与稳定性',  1, '警告', 1, '{"dir":"upper","pass":50,"warn":200,"failEnabled":true}',  '关注指标变化趋势，必要时排查集群负载'),
    ('PERF_REQUEST_LATENCY_MAX', '请求最大延迟',                   'PERF',    '性能与稳定性',  1, '警告', 1, '{"dir":"upper","pass":200,"warn":1000,"failEnabled":true}','关注指标变化趋势，必要时排查集群负载'),
    ('PERF_NETWORK_IO',          '网络 IO 比例',                   'PERF',    '性能与稳定性',  1, '提示', 1, '{"dir":"upper","pass":70,"warn":90,"failEnabled":true}',  '关注网络带宽使用情况'),
    ('PERF_PRODUCE_RATE',        '生产速率突降',                   'PERF',    '性能与稳定性',  1, '提示', 1, '{"dir":"upper","pass":30,"warn":60,"failEnabled":true}',  '确认上游生产端是否存在异常'),
    ('PERF_CONSUME_RATE',        '消费速率突降',                   'PERF',    '性能与稳定性',  1, '提示', 1, '{"dir":"upper","pass":30,"warn":60,"failEnabled":true}',  '确认下游消费端是否存在异常')
ON DUPLICATE KEY UPDATE item_code = item_code;
