package cn.com.cintel.kafkamonitor.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * 告警事件（规则命中后产生，支持持续/恢复生命周期）
 */
@Entity
@Table(name = "alert_event")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class AlertEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "rule_id")
    private Long ruleId;

    @Column(name = "rule_name", length = 100)
    private String ruleName;

    @Column(name = "cluster_name", length = 100)
    private String clusterName;

    @Column(name = "metric_type", length = 50)
    private String metricType;

    @Column(name = "severity", length = 20)
    private String severity;

    @Column(name = "condition_op", length = 10)
    private String conditionOp;

    @Column(name = "metric_value", nullable = false)
    private Double metricValue;

    @Column(name = "threshold", nullable = false)
    private Double threshold;

    @Column(name = "message", columnDefinition = "TEXT")
    private String message;

    /** FIRING / RESOLVED */
    @Column(name = "status", length = 20)
    @Builder.Default
    private String status = "FIRING";

    /** 已通知渠道名称列表（逗号分隔） */
    @Column(name = "notified_channels", columnDefinition = "TEXT")
    private String notifiedChannels;

    /** 是否已读（系统内通知的已读标记） */
    @Column(name = "read_flag")
    @Builder.Default
    private Boolean readFlag = false;

    @Column(name = "first_fired_at")
    private LocalDateTime firstFiredAt;

    @Column(name = "last_fired_at")
    private LocalDateTime lastFiredAt;

    @Column(name = "resolved_at")
    private LocalDateTime resolvedAt;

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
