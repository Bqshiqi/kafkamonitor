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
