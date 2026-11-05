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
    INDEX idx_metrics_time (cluster_name, metric_type, recorded_at),
    INDEX idx_metrics_recorded_at (recorded_at)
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

-- ==================== V14: RBAC（多角色 + 细粒度权限）与登录安全字段 ====================
-- 角色表
CREATE TABLE IF NOT EXISTS sys_role (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    role_code VARCHAR(50) NOT NULL UNIQUE COMMENT '角色编码(ADMIN/OPERATOR/VIEWER/自定义)',
    role_name VARCHAR(100) NOT NULL COMMENT '角色名称',
    description VARCHAR(255) DEFAULT NULL COMMENT '描述',
    builtin TINYINT(1) NOT NULL DEFAULT 0 COMMENT '是否内置角色: 1-内置(不可删除) 0-自定义',
    create_time DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    update_time DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='角色表';

-- 权限表
CREATE TABLE IF NOT EXISTS sys_permission (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    perm_code VARCHAR(80) NOT NULL UNIQUE COMMENT '权限编码',
    perm_name VARCHAR(100) NOT NULL COMMENT '权限名称',
    perm_group VARCHAR(50) NOT NULL COMMENT '权限分组',
    create_time DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='权限表';

-- 角色-权限关联
CREATE TABLE IF NOT EXISTS sys_role_permission (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    role_id BIGINT NOT NULL COMMENT '角色ID',
    perm_id BIGINT NOT NULL COMMENT '权限ID',
    UNIQUE KEY uk_role_perm (role_id, perm_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='角色权限关联表';

-- 用户-角色关联（多角色）
CREATE TABLE IF NOT EXISTS sys_user_role (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_id BIGINT NOT NULL COMMENT '用户ID',
    role_id BIGINT NOT NULL COMMENT '角色ID',
    UNIQUE KEY uk_user_role (user_id, role_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='用户角色关联表';

-- 用户登录安全字段（若已存在请忽略报错）
ALTER TABLE sys_user ADD COLUMN failed_attempts INT NOT NULL DEFAULT 0 COMMENT '连续登录失败次数';
ALTER TABLE sys_user ADD COLUMN locked_until DATETIME DEFAULT NULL COMMENT '锁定截止时间';
ALTER TABLE sys_user ADD COLUMN last_login_time DATETIME DEFAULT NULL COMMENT '最近登录时间';
ALTER TABLE sys_user ADD COLUMN last_login_ip VARCHAR(64) DEFAULT NULL COMMENT '最近登录IP';
ALTER TABLE sys_user ADD COLUMN password_updated_at DATETIME DEFAULT NULL COMMENT '密码最近修改时间';
ALTER TABLE sys_user ADD COLUMN must_change_password TINYINT(1) NOT NULL DEFAULT 0 COMMENT '是否需要强制修改密码';

-- 权限种子（INSERT IGNORE 保证可重复执行）
INSERT IGNORE INTO sys_permission (perm_code, perm_name, perm_group) VALUES
('cluster:manage','集群配置管理','集群'),
('topic:create','创建 Topic','Topic'),
('topic:delete','删除 Topic','Topic'),
('topic:alter','变更分区/副本/截断','Topic'),
('consumergroup:manage','消费组管理(位点重置/删除)','消费者组'),
('partition:manage','分区运维(重分配/Leader选举/Broker配置)','分区'),
('message:view','浏览/消费消息','消息'),
('message:produce','生产消息','消息'),
('connect:manage','Connect 管理','Connect'),
('alert:manage','告警规则/渠道管理','告警'),
('alert:handle','告警事件处理','告警'),
('user:manage','用户管理','系统'),
('role:manage','角色权限管理','系统'),
('audit:view','审计日志查看','系统');

-- 内置角色
INSERT IGNORE INTO sys_role (role_code, role_name, description, builtin) VALUES
('ADMIN','管理员','拥有全部权限',1),
('OPERATOR','运维','监控 + 运维操作',1),
('VIEWER','只读','仅查看监控与浏览消息',1);

-- 角色-权限映射：ADMIN 全部
INSERT IGNORE INTO sys_role_permission (role_id, perm_id)
SELECT r.id, p.id FROM sys_role r JOIN sys_permission p WHERE r.role_code = 'ADMIN';
-- OPERATOR：除 集群/用户/角色/审计 外全部
INSERT IGNORE INTO sys_role_permission (role_id, perm_id)
SELECT r.id, p.id FROM sys_role r JOIN sys_permission p
WHERE r.role_code = 'OPERATOR' AND p.perm_code NOT IN ('cluster:manage','user:manage','role:manage','audit:view');
-- VIEWER：仅浏览消息
INSERT IGNORE INTO sys_role_permission (role_id, perm_id)
SELECT r.id, p.id FROM sys_role r JOIN sys_permission p
WHERE r.role_code = 'VIEWER' AND p.perm_code IN ('message:view');

-- 默认管理员绑定 ADMIN 角色
INSERT IGNORE INTO sys_user_role (user_id, role_id)
SELECT u.id, r.id FROM sys_user u JOIN sys_role r
WHERE u.username = 'admin' AND r.role_code = 'ADMIN';

-- ==================== V15: 操作审计日志 ====================
CREATE TABLE IF NOT EXISTS audit_log (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    user_id BIGINT DEFAULT NULL COMMENT '操作用户ID',
    username VARCHAR(50) DEFAULT NULL COMMENT '操作用户名',
    action VARCHAR(50) NOT NULL COMMENT '动作编码',
    resource_type VARCHAR(30) DEFAULT NULL COMMENT '资源类型',
    resource_key VARCHAR(200) DEFAULT NULL COMMENT '资源标识',
    cluster_name VARCHAR(100) DEFAULT NULL COMMENT '所属集群',
    detail VARCHAR(2000) DEFAULT NULL COMMENT '参数摘要(已脱敏)',
    result VARCHAR(10) NOT NULL DEFAULT 'SUCCESS' COMMENT '结果: SUCCESS/FAIL',
    error_msg VARCHAR(500) DEFAULT NULL COMMENT '失败原因',
    client_ip VARCHAR(64) DEFAULT NULL COMMENT '客户端IP',
    user_agent VARCHAR(300) DEFAULT NULL COMMENT 'User-Agent',
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '记录时间',
    INDEX idx_audit_user (username),
    INDEX idx_audit_action (action),
    INDEX idx_audit_cluster (cluster_name),
    INDEX idx_audit_created (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='操作审计日志';

-- ==================== V16: 巡检报告 ====================
CREATE TABLE IF NOT EXISTS inspection_report (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    report_no VARCHAR(64) NOT NULL COMMENT '报告编号',
    cluster_name VARCHAR(100) NOT NULL COMMENT '集群名称',
    score INT NOT NULL DEFAULT 0 COMMENT '健康总分 0~100',
    grade VARCHAR(20) NOT NULL DEFAULT 'DANGER' COMMENT '评级编码',
    grade_name VARCHAR(20) DEFAULT NULL COMMENT '评级名称',
    total_items INT NOT NULL DEFAULT 0 COMMENT '巡检项总数',
    passed_count INT NOT NULL DEFAULT 0 COMMENT '通过数',
    warn_count INT NOT NULL DEFAULT 0 COMMENT '警告数',
    failed_count INT NOT NULL DEFAULT 0 COMMENT '失败数',
    collect_failed_count INT NOT NULL DEFAULT 0 COMMENT '采集失败数(不计入总分)',
    trigger_type VARCHAR(20) NOT NULL DEFAULT 'MANUAL' COMMENT '触发方式: MANUAL/SCHEDULE',
    range_type VARCHAR(20) DEFAULT 'REALTIME' COMMENT '数据范围',
    capped TINYINT(1) NOT NULL DEFAULT 0 COMMENT '是否触发总分封顶',
    duration_ms BIGINT DEFAULT 0 COMMENT '耗时(毫秒)',
    start_time DATETIME DEFAULT NULL COMMENT '巡检开始时间',
    end_time DATETIME DEFAULT NULL COMMENT '巡检结束时间',
    created_by VARCHAR(50) DEFAULT NULL COMMENT '创建人',
    created_at DATETIME NOT NULL COMMENT '创建时间',
    INDEX idx_inspection_report_query (cluster_name, created_at),
    INDEX idx_inspection_report_created (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='巡检报告主表';

CREATE TABLE IF NOT EXISTS inspection_item (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    report_id BIGINT NOT NULL COMMENT '关联报告ID',
    category VARCHAR(50) DEFAULT NULL COMMENT '维度编码',
    category_name VARCHAR(50) DEFAULT NULL COMMENT '维度名称',
    item_code VARCHAR(64) DEFAULT NULL COMMENT '巡检项编码',
    item_name VARCHAR(100) DEFAULT NULL COMMENT '巡检项名称',
    status VARCHAR(20) DEFAULT NULL COMMENT '状态: PASS/WARN/FAIL/COLLECT_FAILED',
    metric_value VARCHAR(200) DEFAULT NULL COMMENT '实测值',
    threshold VARCHAR(500) DEFAULT NULL COMMENT '判定阈值描述',
    severity VARCHAR(20) DEFAULT NULL COMMENT '严重级别',
    message VARCHAR(500) DEFAULT NULL COMMENT '结论说明',
    suggestion VARCHAR(500) DEFAULT NULL COMMENT '处置建议',
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    INDEX idx_inspection_item_report (report_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='巡检项明细表';

-- ==================== V17: 巡检配置 ====================
CREATE TABLE IF NOT EXISTS inspection_item_config (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    item_code VARCHAR(64) NOT NULL COMMENT '巡检项编码',
    item_name VARCHAR(100) DEFAULT NULL COMMENT '巡检项名称',
    category VARCHAR(50) DEFAULT NULL COMMENT '维度编码',
    category_name VARCHAR(50) DEFAULT NULL COMMENT '维度名称',
    enabled TINYINT(1) NOT NULL DEFAULT 1 COMMENT '是否启用',
    severity VARCHAR(20) DEFAULT NULL COMMENT '严重级别',
    weight DECIMAL(5,2) NOT NULL DEFAULT 1.00 COMMENT '权重(系统固定值)',
    threshold_config JSON DEFAULT NULL COMMENT '分级阈值 {"dir":"upper|lower|none","pass":0,"warn":10,"failEnabled":true}',
    suggestion VARCHAR(500) DEFAULT NULL COMMENT '处置建议',
    updated_by VARCHAR(50) DEFAULT NULL COMMENT '修改人',
    updated_at DATETIME DEFAULT NULL COMMENT '修改时间',
    UNIQUE KEY uk_inspection_item_code (item_code)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='巡检项配置表';

CREATE TABLE IF NOT EXISTS inspection_setting (
    setting_key VARCHAR(64) NOT NULL COMMENT '设置项',
    setting_value VARCHAR(255) DEFAULT NULL COMMENT '设置值',
    updated_by VARCHAR(50) DEFAULT NULL COMMENT '修改人',
    updated_at DATETIME DEFAULT NULL COMMENT '修改时间',
    PRIMARY KEY (setting_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='巡检设置表';

-- 定时巡检默认关闭
INSERT IGNORE INTO inspection_setting (setting_key, setting_value) VALUES
    ('schedule.enabled', 'false'),
    ('schedule.cron', '0 0 8 * * ?');

-- 巡检项默认配置（dir: upper=越小越好 / lower=越大越好 / none=系统直接判定）
INSERT IGNORE INTO inspection_item_config
    (item_code, item_name, category, category_name, enabled, severity, weight, threshold_config, suggestion) VALUES
    ('CLUSTER_BROKER_ONLINE',    'Broker 在线率',                   'CLUSTER', '集群与 Broker', 1, '严重', 1, '{"dir":"lower","pass":100,"warn":80,"failEnabled":true}',   '检查离线 Broker 的进程状态与网络连通性'),
    ('CLUSTER_CONTROLLER',       'Active Controller',               'CLUSTER', '集群与 Broker', 1, '严重', 1, '{"dir":"none"}',                                            '检查 Broker 状态与元数据服务（ZK / KRaft）'),
    ('CLUSTER_ID',               '集群 ID 一致性',                  'CLUSTER', '集群与 Broker', 1, '严重', 1, '{"dir":"none"}',                                            '检查 Broker 元数据一致性'),
    ('CLUSTER_UNDER_REPLICATED', '副本不足分区数',                  'CLUSTER', '集群与 Broker', 1, '警告', 1, '{"dir":"upper","pass":0,"warn":10,"failEnabled":true}',    '检查副本同步情况与 Broker 负载'),
    ('CLUSTER_OFFLINE_PARTITION','离线分区数',                      'CLUSTER', '集群与 Broker', 1, '严重', 1, '{"dir":"upper","pass":0,"warn":0,"failEnabled":true}',     '紧急处理：检查对应 Topic 的 Leader 与副本所在 Broker'),
    ('CLUSTER_ISR_RATIO',        'ISR 比例',                        'CLUSTER', '集群与 Broker', 1, '警告', 1, '{"dir":"lower","pass":99,"warn":95,"failEnabled":true}',   '关注 ISR 收缩，排查慢副本与网络抖动'),
    ('CLUSTER_DISK_USAGE',       '磁盘使用率',                      'CLUSTER', '集群与 Broker', 1, '警告', 1, '{"dir":"upper","pass":80,"warn":90,"failEnabled":true}',   '关注 Broker 磁盘容量，必要时清理或扩容'),
    ('CLUSTER_ACTIVE_ALERTS',    '活跃告警事件数',                  'CLUSTER', '集群与 Broker', 1, '警告', 1, '{"dir":"upper","pass":0,"warn":3,"failEnabled":true}',     '前往告警中心查看并处理'),
    ('CLUSTER_CONN_COUNT',       '集群连接数',                      'CLUSTER', '集群与 Broker', 1, '警告', 1, '{"dir":"upper","pass":1000,"warn":3000,"failEnabled":true}', '排查异常客户端连接泄漏与客户端重复创建'),
    ('CLUSTER_REASSIGNMENT_ACTIVE','重分配中的分区数',               'CLUSTER', '集群与 Broker', 1, '警告', 1, '{"dir":"upper","pass":0,"warn":10,"failEnabled":false}',    '等待分区重分配完成，期间不要叠加新的迁移任务'),
    ('TOPIC_SINGLE_REPLICA',     '单副本 Topic 数量',               'TOPIC',   'Topic 与副本',  1, '警告', 1, '{"dir":"upper","pass":0,"warn":5,"failEnabled":true}',     '建议将关键 Topic 副本因子调整为 ≥2'),
    ('TOPIC_RF_LT_MIN_ISR',      'RF < min.insync.replicas 的 Topic','TOPIC',  'Topic 与副本',  1, '严重', 1, '{"dir":"upper","pass":0,"warn":0,"failEnabled":true}',     '提高副本因子或下调 min.insync.replicas'),
    ('TOPIC_INTERNAL_HEALTH',    '内部 Topic 健康',                 'TOPIC',   'Topic 与副本',  1, '警告', 1, '{"dir":"upper","pass":0,"warn":0,"failEnabled":false}',    '内部 Topic 异常会影响消费位点，建议优先处理'),
    ('TOPIC_NO_TRAFFIC',         '无流量 Topic 数量',               'TOPIC',   'Topic 与副本',  1, '提示', 1, '{"dir":"upper","pass":0,"warn":0,"failEnabled":false}',    '确认是否为废弃 Topic，可考虑清理'),
    ('TOPIC_PARTITION_BALANCE',  '分区分布均衡性',                  'TOPIC',   'Topic 与副本',  1, '提示', 1, '{"dir":"upper","pass":20,"warn":50,"failEnabled":true}',   '可通过分区重分配工具均衡 Leader 分布'),
    ('TOPIC_UNCLEAN_LEADER',     '开启 unclean 选举的 Topic 数',     'TOPIC',   'Topic 与副本',  1, '严重', 1, '{"dir":"upper","pass":0,"warn":0,"failEnabled":true}',     '关闭 unclean.leader.election.enable，避免 ISR 不足时选出落后副本导致静默丢消息'),
    ('GROUP_TOTAL_LAG',          '消费组总积压量',                  'GROUP',   '消费组与积压',  1, '警告', 1, '{"dir":"upper","pass":0,"warn":10000,"failEnabled":true}',  '关注积压趋势，必要时扩容消费者'),
    ('GROUP_TOP_LAG',            '单组最大积压量',                  'GROUP',   '消费组与积压',  1, '警告', 1, '{"dir":"upper","pass":1000,"warn":10000,"failEnabled":true}','检查该消费组的消费能力与业务处理耗时'),
    ('GROUP_REBALANCE_ACTIVE',   '非 Stable 状态消费组数',          'GROUP',   '消费组与积压',  1, '警告', 1, '{"dir":"upper","pass":0,"warn":0,"failEnabled":false}',    '排查是否存在频繁重平衡或消费者异常退出'),
    ('GROUP_NO_CONSUMER_LAG',    '无消费者但有积压的组数',          'GROUP',   '消费组与积压',  1, '严重', 1, '{"dir":"upper","pass":0,"warn":0,"failEnabled":true}',     '确认消费者是否下线，必要时恢复消费者实例'),
    ('GROUP_CONSUME_SLOW',       '消费速率是否落后于生产',          'GROUP',   '消费组与积压',  1, '警告', 1, '{"dir":"lower","pass":50,"warn":20,"failEnabled":true}',   '关注消费滞后，必要时扩容消费者提升吞吐'),
    ('GROUP_REBALANCE_RECENT',   '近 6 小时出现重平衡的消费组数',    'GROUP',   '消费组与积压',  1, '警告', 1, '{"dir":"upper","pass":0,"warn":3,"failEnabled":false}',   '排查消费者实例是否频繁启停、会话超时或长时间 GC 停顿'),
    ('PERF_REQUEST_LATENCY_AVG', '请求平均延迟',                    'PERF',    '性能与稳定性',  1, '警告', 1, '{"dir":"upper","pass":50,"warn":200,"failEnabled":true}',   '关注指标变化趋势，必要时排查集群负载'),
    ('PERF_REQUEST_LATENCY_MAX', '请求最大延迟',                    'PERF',    '性能与稳定性',  1, '警告', 1, '{"dir":"upper","pass":200,"warn":1000,"failEnabled":true}', '关注指标变化趋势，必要时排查集群负载'),
    ('PERF_NETWORK_IO',          '网络 IO 比例',                    'PERF',    '性能与稳定性',  1, '提示', 1, '{"dir":"upper","pass":70,"warn":90,"failEnabled":true}',   '关注网络带宽使用情况'),
    ('PERF_PRODUCE_RATE',        '生产速率突降',                    'PERF',    '性能与稳定性',  1, '提示', 1, '{"dir":"upper","pass":30,"warn":60,"failEnabled":true}',   '确认上游生产端是否存在异常'),
    ('PERF_CONSUME_RATE',        '消费速率突降',                    'PERF',    '性能与稳定性',  1, '提示', 1, '{"dir":"upper","pass":30,"warn":60,"failEnabled":true}',   '确认下游消费端是否存在异常'),
    ('PERF_IO_WAIT',             'IO 等待比例',                      'PERF',    '性能与稳定性',  1, '警告', 1, '{"dir":"upper","pass":30,"warn":60,"failEnabled":true}',   '关注磁盘 IO 瓶颈，排查大流量写入或磁盘老化'),
    ('PERF_CONN_RATE',           '连接创建速率',                     'PERF',    '性能与稳定性',  1, '警告', 1, '{"dir":"upper","pass":50,"warn":200,"failEnabled":true}',  '频繁建连多为客户端未复用连接，或 Broker 侧超时主动断开');

-- ==================== V18: 巡检报告权限 ====================
INSERT IGNORE INTO sys_permission (perm_code, perm_name, perm_group) VALUES
    ('inspection:view',   '巡检报告查看',               '巡检'),
    ('inspection:run',    '巡检执行(手动巡检/删除报告)', '巡检'),
    ('inspection:export', '巡检报告导出PDF',            '巡检'),
    ('inspection:config', '巡检项与定时配置',            '巡检');

-- ADMIN：全部巡检权限
INSERT IGNORE INTO sys_role_permission (role_id, perm_id)
SELECT r.id, p.id FROM sys_role r JOIN sys_permission p
WHERE r.role_code = 'ADMIN' AND p.perm_code LIKE 'inspection:%';
-- OPERATOR：查看 / 执行 / 导出
INSERT IGNORE INTO sys_role_permission (role_id, perm_id)
SELECT r.id, p.id FROM sys_role r JOIN sys_permission p
WHERE r.role_code = 'OPERATOR'
  AND p.perm_code IN ('inspection:view', 'inspection:run', 'inspection:export');
-- VIEWER：仅查看
INSERT IGNORE INTO sys_role_permission (role_id, perm_id)
SELECT r.id, p.id FROM sys_role r JOIN sys_permission p
WHERE r.role_code = 'VIEWER' AND p.perm_code = 'inspection:view';

-- ==================== V19: 消费/生产量统计 ====================
CREATE TABLE IF NOT EXISTS consumer_stat_topic (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    cluster_name VARCHAR(100) NOT NULL COMMENT '集群名称',
    topic_name VARCHAR(200) NOT NULL COMMENT 'Topic名称（* 表示全部Topic）',
    enabled TINYINT(1) NOT NULL DEFAULT 1 COMMENT '是否纳入统计',
    updated_by VARCHAR(50) DEFAULT NULL COMMENT '修改人',
    updated_at DATETIME DEFAULT NULL COMMENT '修改时间',
    UNIQUE KEY uk_consumer_stat_topic (cluster_name, topic_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='消费量统计范围配置';

CREATE TABLE IF NOT EXISTS consumer_offset_baseline (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    cluster_name VARCHAR(100) NOT NULL COMMENT '集群名称',
    topic_name VARCHAR(200) NOT NULL COMMENT 'Topic名称',
    group_id VARCHAR(300) NOT NULL COMMENT '消费者组',
    partition_no INT NOT NULL COMMENT '分区号',
    last_offset BIGINT NOT NULL DEFAULT 0 COMMENT '上一轮 committed offset',
    updated_at DATETIME DEFAULT NULL COMMENT '更新时间',
    UNIQUE KEY uk_consumer_offset_baseline (cluster_name, topic_name, group_id, partition_no)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='消费位点基线';

CREATE TABLE IF NOT EXISTS consumer_hourly_stat (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    stat_hour DATETIME NOT NULL COMMENT '统计小时（整点对齐）',
    cluster_name VARCHAR(100) NOT NULL COMMENT '集群名称',
    topic_name VARCHAR(200) NOT NULL COMMENT 'Topic名称',
    group_id VARCHAR(300) NOT NULL COMMENT '消费者组',
    msg_count BIGINT NOT NULL DEFAULT 0 COMMENT '消费条数',
    updated_at DATETIME DEFAULT NULL COMMENT '更新时间',
    UNIQUE KEY uk_consumer_hourly_stat (stat_hour, cluster_name, topic_name, group_id),
    INDEX idx_consumer_hourly_query (cluster_name, topic_name, stat_hour)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='消费量小时统计';

CREATE TABLE IF NOT EXISTS topic_offset_baseline (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    cluster_name VARCHAR(100) NOT NULL COMMENT '集群名称',
    topic_name VARCHAR(200) NOT NULL COMMENT 'Topic名称',
    last_offset BIGINT NOT NULL DEFAULT 0 COMMENT '上一轮 log end offset 之和',
    updated_at DATETIME DEFAULT NULL COMMENT '更新时间',
    UNIQUE KEY uk_topic_offset_baseline (cluster_name, topic_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='生产位点基线';

CREATE TABLE IF NOT EXISTS produce_hourly_stat (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    stat_hour DATETIME NOT NULL COMMENT '统计小时（整点对齐）',
    cluster_name VARCHAR(100) NOT NULL COMMENT '集群名称',
    topic_name VARCHAR(200) NOT NULL COMMENT 'Topic名称',
    msg_count BIGINT NOT NULL DEFAULT 0 COMMENT '生产条数',
    active_producers INT NOT NULL DEFAULT 0 COMMENT '活跃生产者数量（辅助指标）',
    updated_at DATETIME DEFAULT NULL COMMENT '更新时间',
    UNIQUE KEY uk_produce_hourly_stat (stat_hour, cluster_name, topic_name),
    INDEX idx_produce_hourly_query (cluster_name, topic_name, stat_hour)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='生产量小时统计';

-- ==================== V20: 消费量统计权限 ====================
INSERT IGNORE INTO sys_permission (perm_code, perm_name, perm_group) VALUES
    ('consumption:view',   '消费量统计查看', '统计'),
    ('consumption:config', '消费量统计配置', '统计');

-- ADMIN：全部
INSERT IGNORE INTO sys_role_permission (role_id, perm_id)
SELECT r.id, p.id FROM sys_role r JOIN sys_permission p
WHERE r.role_code = 'ADMIN' AND p.perm_code LIKE 'consumption:%';
-- OPERATOR：全部
INSERT IGNORE INTO sys_role_permission (role_id, perm_id)
SELECT r.id, p.id FROM sys_role r JOIN sys_permission p
WHERE r.role_code = 'OPERATOR' AND p.perm_code LIKE 'consumption:%';
-- VIEWER：仅查看
INSERT IGNORE INTO sys_role_permission (role_id, perm_id)
SELECT r.id, p.id FROM sys_role r JOIN sys_permission p
WHERE r.role_code = 'VIEWER' AND p.perm_code = 'consumption:view';

-- ==================== V22: Kafka ACL 管理权限 ====================
INSERT IGNORE INTO sys_permission (perm_code, perm_name, perm_group) VALUES
    ('acl:view',   'ACL 查看', 'ACL'),
    ('acl:manage', 'ACL 增删', 'ACL');

-- ADMIN：全部
INSERT IGNORE INTO sys_role_permission (role_id, perm_id)
SELECT r.id, p.id FROM sys_role r JOIN sys_permission p
WHERE r.role_code = 'ADMIN' AND p.perm_code LIKE 'acl:%';
-- OPERATOR：全部
INSERT IGNORE INTO sys_role_permission (role_id, perm_id)
SELECT r.id, p.id FROM sys_role r JOIN sys_permission p
WHERE r.role_code = 'OPERATOR' AND p.perm_code LIKE 'acl:%';
-- VIEWER：仅查看
INSERT IGNORE INTO sys_role_permission (role_id, perm_id)
SELECT r.id, p.id FROM sys_role r JOIN sys_permission p
WHERE r.role_code = 'VIEWER' AND p.perm_code = 'acl:view';
