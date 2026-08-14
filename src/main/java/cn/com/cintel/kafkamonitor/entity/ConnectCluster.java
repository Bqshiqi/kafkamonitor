package cn.com.cintel.kafkamonitor.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * Kafka Connect 集群实例
 * 一个 Kafka 集群可关联多个 Connect 集群实例
 */
@Entity
@Table(name = "connect_cluster", indexes = {
        @Index(name = "idx_connect_cluster_name", columnList = "cluster_name")
}, uniqueConstraints = {
        @UniqueConstraint(name = "uk_cluster_connect_name", columnNames = {"cluster_name", "connect_name"})
})
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ConnectCluster {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /** 所属 Kafka 集群名称 */
    @Column(name = "cluster_name", nullable = false, length = 100)
    private String clusterName;

    /** Connect 实例名称（同一 Kafka 集群下唯一） */
    @Column(name = "connect_name", nullable = false, length = 100)
    private String connectName;

    /** Connect REST API 地址 */
    @Column(name = "connect_url", nullable = false, length = 500)
    private String connectUrl;

    /** 是否启用 */
    @Column(name = "enabled")
    @Builder.Default
    private Boolean enabled = true;

    /** 备注 */
    @Column(name = "remark", length = 500)
    private String remark;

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
