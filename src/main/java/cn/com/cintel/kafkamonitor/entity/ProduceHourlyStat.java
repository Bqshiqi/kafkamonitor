package cn.com.cintel.kafkamonitor.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * 生产量小时统计（Topic 维度）
 */
@Entity
@Table(name = "produce_hourly_stat", uniqueConstraints = {
        @UniqueConstraint(name = "uk_produce_hourly_stat",
                columnNames = {"stat_hour", "cluster_name", "topic_name"})
}, indexes = {
        @Index(name = "idx_produce_hourly_query", columnList = "cluster_name, topic_name, stat_hour")
})
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ProduceHourlyStat {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /** 统计小时（整点对齐） */
    @Column(name = "stat_hour", nullable = false)
    private LocalDateTime statHour;

    @Column(name = "cluster_name", nullable = false, length = 100)
    private String clusterName;

    @Column(name = "topic_name", nullable = false, length = 200)
    private String topicName;

    @Column(name = "msg_count", nullable = false)
    @Builder.Default
    private Long msgCount = 0L;

    /** 活跃生产者数量（辅助指标，来自 producerId 统计；-1 表示未采集） */
    @Column(name = "active_producers", nullable = false)
    @Builder.Default
    private Integer activeProducers = 0;

    @Column(name = "updated_at")
    private LocalDateTime updatedAt;
}
