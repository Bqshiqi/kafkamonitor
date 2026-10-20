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
