package cn.com.cintel.kafkamonitor.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.time.LocalDateTime;

/**
 * 集群节点信息实体（持久化到 MySQL）
 */
@Entity
@Table(name = "broker_node", uniqueConstraints = {
        @UniqueConstraint(columnNames = {"cluster_name", "broker_id"})
})
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class BrokerNode {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /** 集群名称（页面不展示，仅存储） */
    @Column(name = "cluster_name", nullable = false, length = 100)
    private String clusterName;

    /** Broker ID */
    @Column(name = "broker_id", nullable = false)
    private Integer brokerId;

    /** 主机地址 */
    @Column(name = "host", nullable = false, length = 200)
    private String host;

    /** 端口 */
    @Column(name = "port", nullable = false)
    private Integer port;

    /** 机架信息 */
    @Column(name = "rack", length = 100)
    private String rack;

    /** 在线状态: online / offline */
    @Column(name = "status", nullable = false, length = 20)
    private String status;

    /** 是否为控制器 */
    @Column(name = "is_controller")
    @Builder.Default
    private Boolean isController = false;

    /** 最后一次探测时间 */
    @Column(name = "last_check_time")
    private LocalDateTime lastCheckTime;

    /** 创建时间 */
    @Column(name = "create_time")
    private LocalDateTime createTime;

    /** 更新时间 */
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
