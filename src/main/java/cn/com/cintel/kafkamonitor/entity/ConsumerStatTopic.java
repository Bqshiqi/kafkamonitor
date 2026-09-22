package cn.com.cintel.kafkamonitor.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * 消费量统计范围配置（Topic 白名单；topic_name = '*' 表示全部 Topic）
 */
@Entity
@Table(name = "consumer_stat_topic", uniqueConstraints = {
        @UniqueConstraint(name = "uk_consumer_stat_topic", columnNames = {"cluster_name", "topic_name"})
})
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ConsumerStatTopic {

    /** 全部 Topic 的通配值 */
    public static final String WILDCARD = "*";

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "cluster_name", nullable = false, length = 100)
    private String clusterName;

    @Column(name = "topic_name", nullable = false, length = 200)
    private String topicName;

    @Column(name = "enabled", nullable = false)
    @Builder.Default
    private Boolean enabled = true;

    @Column(name = "updated_by", length = 50)
    private String updatedBy;

    @Column(name = "updated_at")
    private LocalDateTime updatedAt;
}
