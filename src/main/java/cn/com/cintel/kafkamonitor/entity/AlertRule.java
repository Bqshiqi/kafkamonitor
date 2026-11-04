package cn.com.cintel.kafkamonitor.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * 告警规则
 */
@Entity
@Table(name = "alert_rule")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class AlertRule {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /** 规则名称 */
    @Column(name = "rule_name", nullable = false, length = 100)
    private String ruleName;

    /** 适用集群：ALL 表示所有启用集群，或具体集群名 */
    @Column(name = "cluster_scope", nullable = false, length = 100)
    @Builder.Default
    private String clusterScope = "ALL";

    /**
     * 监控指标类型：
     * CONSUMER_LAG_TOTAL / UNDER_REPLICATED_PARTITIONS / OFFLINE_PARTITIONS /
     * REBALANCE_ACTIVE / BROKER_OFFLINE_COUNT / DISK_USAGE / PERF_LATENCY_AVG / ONLINE_RATIO
     */
    @Column(name = "metric_type", nullable = false, length = 50)
    private String metricType;

    /** 比较条件：GT / GTE / LT / LTE / EQ */
    @Column(name = "condition_op", nullable = false, length = 10)
    @Builder.Default
    private String conditionOp = "GT";

    /** 阈值 */
    @Column(name = "threshold", nullable = false)
    private Double threshold;

    /** 严重级别：INFO / WARNING / CRITICAL */
    @Column(name = "severity", nullable = false, length = 20)
    @Builder.Default
    private String severity = "WARNING";

    /** 持续分钟数（达到阈值并维持该时长后才触发，避免抖动误报） */
    @Column(name = "for_minutes")
    @Builder.Default
    private Integer forMinutes = 1;

    /** 通知渠道ID列表，逗号分隔；为空或 "ALL" 表示使用全部启用渠道 */
    @Column(name = "channel_ids", length = 500)
    private String channelIds;

    /** 是否启用 */
    @Column(name = "enabled")
    @Builder.Default
    private Boolean enabled = true;

    /** 静默截止时间：非空且未到期时跳过评估（不产生事件、不发通知），用于发版/压测等维护窗口 */
    @Column(name = "silence_until")
    private LocalDateTime silenceUntil;

    /** 静默原因 */
    @Column(name = "silence_reason", length = 200)
    private String silenceReason;

    /**
     * 抑制关联告警：本规则命中（FIRING）期间，同一集群内其它规则产生的事件只记录、不发送外部通知。
     * 用于「根源告警」抑制由它引发的派生告警，避免告警风暴。
     */
    @Column(name = "suppress_related")
    @Builder.Default
    private Boolean suppressRelated = false;

    /** 备注 */
    @Column(name = "description", length = 500)
    private String description;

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
