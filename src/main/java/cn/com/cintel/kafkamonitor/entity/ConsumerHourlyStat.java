package cn.com.cintel.kafkamonitor.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * 消费量小时统计（天粒度由小时汇总得出）
 */
@Entity
@Table(name = "consumer_hourly_stat", uniqueConstraints = {
        @UniqueConstraint(name = "uk_consumer_hourly_stat",
                columnNames = {"stat_hour", "cluster_name", "topic_name", "group_id"})
}, indexes = {
        @Index(name = "idx_consumer_hourly_query", columnList = "cluster_name, topic_name, stat_hour")
})
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ConsumerHourlyStat {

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

    @Column(name = "group_id", nullable = false, length = 300)
    private String groupId;

    @Column(name = "msg_count", nullable = false)
    @Builder.Default
    private Long msgCount = 0L;

    @Column(name = "updated_at")
    private LocalDateTime updatedAt;
}
