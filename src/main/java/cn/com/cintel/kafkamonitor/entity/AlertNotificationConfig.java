package cn.com.cintel.kafkamonitor.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * 告警通知渠道配置（系统内通知 / Webhook / 邮件）
 */
@Entity
@Table(name = "alert_notification_config")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class AlertNotificationConfig {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /** 渠道类型：IN_APP（系统内通知） / WEBHOOK / EMAIL */
    @Column(name = "channel_type", nullable = false, length = 20)
    private String channelType;

    /** 渠道名称 */
    @Column(name = "name", nullable = false, length = 100)
    private String name;

    /** 是否启用 */
    @Column(name = "enabled")
    @Builder.Default
    private Boolean enabled = true;

    /**
     * 配置 JSON：
     * WEBHOOK: {"url":"https://...", "secret":""}
     * EMAIL: {"smtpHost":"smtp.ex.com","smtpPort":465,"username":"","password":"","from":"","to":"a@x.com,b@x.com","useSsl":true}
     */
    @Column(name = "config_json", columnDefinition = "TEXT")
    private String configJson;

    @Column(name = "create_time")
    private LocalDateTime createTime;

    @Column(name = "update_time")
    private LocalDateTime updateTime;

    @PrePersist
    protected void onCreate() {
        createTime = LocalDateTime.now();
        updateTime = LocalDateTime.now();
    }

    @PreUpdate
    protected void onUpdate() {
        updateTime = LocalDateTime.now();
    }
}
