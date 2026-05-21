package cn.com.cintel.kafkamonitor.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.time.LocalDateTime;

/**
 * Topic 信息持久化实体
 */
@Entity
@Table(name = "topic_record", uniqueConstraints = {
        @UniqueConstraint(columnNames = {"cluster_name", "topic_name"})
})
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class TopicRecord {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /** 集群名称 */
    @Column(name = "cluster_name", nullable = false, length = 100)
    private String clusterName;

    /** Topic 名称 */
    @Column(name = "topic_name", nullable = false, length = 300)
    private String topicName;

    /** 分区数 */
    @Column(name = "partition_count")
    private Integer partitionCount;

    /** 副本因子 */
    @Column(name = "replication_factor")
    private Integer replicationFactor;

    /** 是否为内部 Topic */
    @Column(name = "is_internal")
    @Builder.Default
    private Boolean isInternal = false;

    /** 最后刷新时间 */
    @Column(name = "last_refresh_time")
    private LocalDateTime lastRefreshTime;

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
