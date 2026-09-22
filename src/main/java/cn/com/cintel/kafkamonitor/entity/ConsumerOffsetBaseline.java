package cn.com.cintel.kafkamonitor.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * 消费位点基线（按分区记录上一轮 committed offset）
 */
@Entity
@Table(name = "consumer_offset_baseline", uniqueConstraints = {
        @UniqueConstraint(name = "uk_consumer_offset_baseline",
                columnNames = {"cluster_name", "topic_name", "group_id", "partition_no"})
})
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ConsumerOffsetBaseline {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "cluster_name", nullable = false, length = 100)
    private String clusterName;

    @Column(name = "topic_name", nullable = false, length = 200)
    private String topicName;

    @Column(name = "group_id", nullable = false, length = 300)
    private String groupId;

    /** 分区号（列名 partition_no，避开 MySQL 保留字 partition） */
    @Column(name = "partition_no", nullable = false)
    private Integer partition;

    @Column(name = "last_offset", nullable = false)
    @Builder.Default
    private Long lastOffset = 0L;

    @Column(name = "updated_at")
    private LocalDateTime updatedAt;
}
