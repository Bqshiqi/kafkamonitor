package cn.com.cintel.kafkamonitor.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * 生产位点基线（Topic 维度 log end offset 之和）
 */
@Entity
@Table(name = "topic_offset_baseline", uniqueConstraints = {
        @UniqueConstraint(name = "uk_topic_offset_baseline", columnNames = {"cluster_name", "topic_name"})
})
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class TopicOffsetBaseline {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "cluster_name", nullable = false, length = 100)
    private String clusterName;

    @Column(name = "topic_name", nullable = false, length = 200)
    private String topicName;

    @Column(name = "last_offset", nullable = false)
    @Builder.Default
    private Long lastOffset = 0L;

    @Column(name = "updated_at")
    private LocalDateTime updatedAt;
}
