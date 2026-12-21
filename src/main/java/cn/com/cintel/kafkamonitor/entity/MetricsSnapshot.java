package cn.com.cintel.kafkamonitor.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.time.LocalDateTime;

/**
 * 监控指标快照（时间序列数据）
 */
@Entity
@Table(name = "metrics_snapshot", indexes = {
        @Index(name = "idx_metrics_time", columnList = "cluster_name, metric_type, recorded_at")
})
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class MetricsSnapshot {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /** 集群名称 */
    @Column(name = "cluster_name", nullable = false, length = 100)
    private String clusterName;

    /** 指标类型: consumer_lag、consumer_lag_total、topic_msg_rate、group_msg_rate、rebalance_count、disk_usage、isr_ratio 等（权威清单见 MetricsCatalog） */
    @Column(name = "metric_type", nullable = false, length = 50)
    private String metricType;

    /** 维度键: broker-0, group-myapp, topic-orders */
    @Column(name = "metric_key", nullable = false, length = 300)
    private String metricKey;

    /** 指标值 */
    @Column(name = "metric_value", nullable = false)
    private Double metricValue;

    /** 采集时间 */
    @Column(name = "recorded_at", nullable = false)
    private LocalDateTime recordedAt;

    @Column(name = "create_time")
    private LocalDateTime createTime;

    @PrePersist
    protected void onCreate() {
        createTime = LocalDateTime.now();
    }
}
