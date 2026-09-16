-- 告警事件新增「已读」标记，用于系统内通知（站内）的一键已读
ALTER TABLE alert_event
    ADD COLUMN read_flag TINYINT(1) NOT NULL DEFAULT 0 COMMENT '是否已读 0未读/1已读';

ALTER TABLE alert_event
    ADD INDEX idx_read_flag (read_flag);

-- 内置「系统内通知」渠道：仅站内提示，不对外发送 Webhook / 邮件
INSERT INTO alert_notification_config (channel_type, name, enabled, config_json)
SELECT 'IN_APP', '系统内通知', 1, '{}'
FROM DUAL
WHERE NOT EXISTS (
    SELECT 1 FROM alert_notification_config WHERE channel_type = 'IN_APP'
);

-- 历史事件默认视为已读，避免升级后一次性出现大量未读
UPDATE alert_event SET read_flag = 1 WHERE read_flag = 0;
