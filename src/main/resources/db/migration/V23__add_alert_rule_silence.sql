-- ==================== V23: 告警规则静默（维护窗口） ====================
ALTER TABLE alert_rule
    ADD COLUMN silence_until DATETIME NULL COMMENT '静默截止时间；NULL 或已过期表示未静默' AFTER enabled,
    ADD COLUMN silence_reason VARCHAR(200) NULL COMMENT '静默原因（发版 / 压测 / 维护）' AFTER silence_until;

CREATE INDEX idx_alert_rule_silence_until ON alert_rule (silence_until);
