-- 创建系统用户表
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

-- 插入默认管理员(密码: admin)
INSERT INTO sys_user (username, password, nickname, enabled) 
VALUES ('admin', '$2a$10$.KCE43nX9Mwwg45GAZ6nPuI9ZJ/fsJ0Qj6SSHj6EfKpPBqJBSQ89W', '管理员', 1)
ON DUPLICATE KEY UPDATE username = username;
