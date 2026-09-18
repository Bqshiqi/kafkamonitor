-- ==================== V14: RBAC（多角色 + 细粒度权限）与登录安全字段 ====================

-- 1. 角色表
CREATE TABLE IF NOT EXISTS sys_role (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    role_code VARCHAR(50) NOT NULL UNIQUE COMMENT '角色编码(ADMIN/OPERATOR/VIEWER/自定义)',
    role_name VARCHAR(100) NOT NULL COMMENT '角色名称',
    description VARCHAR(255) DEFAULT NULL COMMENT '描述',
    builtin TINYINT(1) NOT NULL DEFAULT 0 COMMENT '是否内置角色: 1-内置(不可删除) 0-自定义',
    create_time DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    update_time DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='角色表';

-- 2. 权限表
CREATE TABLE IF NOT EXISTS sys_permission (
    id BIGINT AUTO_INCREMENT PRIMARY KEY COMMENT '主键ID',
    perm_code VARCHAR(80) NOT NULL UNIQUE COMMENT '权限编码',
    perm_name VARCHAR(100) NOT NULL COMMENT '权限名称',
    perm_group VARCHAR(50) NOT NULL COMMENT '权限分组',
    create_time DATETIME DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='权限表';

-- 3. 角色-权限关联
CREATE TABLE IF NOT EXISTS sys_role_permission (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    role_id BIGINT NOT NULL COMMENT '角色ID',
    perm_id BIGINT NOT NULL COMMENT '权限ID',
    UNIQUE KEY uk_role_perm (role_id, perm_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='角色权限关联表';

-- 4. 用户-角色关联（多角色）
CREATE TABLE IF NOT EXISTS sys_user_role (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_id BIGINT NOT NULL COMMENT '用户ID',
    role_id BIGINT NOT NULL COMMENT '角色ID',
    UNIQUE KEY uk_user_role (user_id, role_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='用户角色关联表';

-- 5. 用户登录安全字段
ALTER TABLE sys_user ADD COLUMN failed_attempts INT NOT NULL DEFAULT 0 COMMENT '连续登录失败次数';
ALTER TABLE sys_user ADD COLUMN locked_until DATETIME DEFAULT NULL COMMENT '锁定截止时间';
ALTER TABLE sys_user ADD COLUMN last_login_time DATETIME DEFAULT NULL COMMENT '最近登录时间';
ALTER TABLE sys_user ADD COLUMN last_login_ip VARCHAR(64) DEFAULT NULL COMMENT '最近登录IP';
ALTER TABLE sys_user ADD COLUMN password_updated_at DATETIME DEFAULT NULL COMMENT '密码最近修改时间';
ALTER TABLE sys_user ADD COLUMN must_change_password TINYINT(1) NOT NULL DEFAULT 0 COMMENT '是否需要强制修改密码';

-- 6. 权限种子（INSERT IGNORE 保证可重复执行，避免 ON DUPLICATE 子句中的列名歧义）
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

-- 7. 内置角色
INSERT IGNORE INTO sys_role (role_code, role_name, description, builtin) VALUES
('ADMIN','管理员','拥有全部权限',1),
('OPERATOR','运维','监控 + 运维操作',1),
('VIEWER','只读','仅查看监控与浏览消息',1);

-- 8. 角色-权限映射（ADMIN 全部）
INSERT IGNORE INTO sys_role_permission (role_id, perm_id)
SELECT r.id, p.id FROM sys_role r JOIN sys_permission p
WHERE r.role_code = 'ADMIN';

-- OPERATOR：除 集群/用户/角色/审计 外全部
INSERT IGNORE INTO sys_role_permission (role_id, perm_id)
SELECT r.id, p.id FROM sys_role r JOIN sys_permission p
WHERE r.role_code = 'OPERATOR'
  AND p.perm_code NOT IN ('cluster:manage','user:manage','role:manage','audit:view');

-- VIEWER：仅浏览消息
INSERT IGNORE INTO sys_role_permission (role_id, perm_id)
SELECT r.id, p.id FROM sys_role r JOIN sys_permission p
WHERE r.role_code = 'VIEWER' AND p.perm_code IN ('message:view');

-- 9. 默认管理员绑定 ADMIN 角色
INSERT IGNORE INTO sys_user_role (user_id, role_id)
SELECT u.id, r.id FROM sys_user u JOIN sys_role r
WHERE u.username = 'admin' AND r.role_code = 'ADMIN';
