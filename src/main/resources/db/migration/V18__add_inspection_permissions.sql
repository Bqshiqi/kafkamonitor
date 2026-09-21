-- ==================== V18: 巡检报告权限 ====================
-- 巡检相关权限编码（与 PermCodes 常量保持一致）
INSERT IGNORE INTO sys_permission (perm_code, perm_name, perm_group) VALUES
    ('inspection:view',   '巡检报告查看',              '巡检'),
    ('inspection:run',    '巡检执行(手动巡检/删除报告)', '巡检'),
    ('inspection:export', '巡检报告导出PDF',           '巡检'),
    ('inspection:config', '巡检项与定时配置',           '巡检');

-- ADMIN：全部巡检权限
INSERT IGNORE INTO sys_role_permission (role_id, perm_id)
SELECT r.id, p.id FROM sys_role r JOIN sys_permission p
WHERE r.role_code = 'ADMIN' AND p.perm_code LIKE 'inspection:%';

-- OPERATOR：查看 / 执行 / 导出（不含配置）
INSERT IGNORE INTO sys_role_permission (role_id, perm_id)
SELECT r.id, p.id FROM sys_role r JOIN sys_permission p
WHERE r.role_code = 'OPERATOR'
  AND p.perm_code IN ('inspection:view', 'inspection:run', 'inspection:export');

-- VIEWER：仅查看
INSERT IGNORE INTO sys_role_permission (role_id, perm_id)
SELECT r.id, p.id FROM sys_role r JOIN sys_permission p
WHERE r.role_code = 'VIEWER' AND p.perm_code = 'inspection:view';
