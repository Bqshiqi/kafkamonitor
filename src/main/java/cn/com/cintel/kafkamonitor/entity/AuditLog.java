package cn.com.cintel.kafkamonitor.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * 操作审计日志
 */
@Entity
@Table(name = "audit_log")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class AuditLog {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "user_id")
    private Long userId;

    @Column(name = "username", length = 50)
    private String username;

    /** 动作编码，如 TOPIC_DELETE / OFFSET_RESET / LOGIN_SUCCESS */
    @Column(name = "action", nullable = false, length = 50)
    private String action;

    /** 资源类型，如 TOPIC / CONSUMER_GROUP / CLUSTER / USER */
    @Column(name = "resource_type", length = 30)
    private String resourceType;

    /** 资源标识（Topic 名 / 组名 / 集群名等） */
    @Column(name = "resource_key", length = 200)
    private String resourceKey;

    @Column(name = "cluster_name", length = 100)
    private String clusterName;

    /** 参数摘要（敏感信息已脱敏） */
    @Column(name = "detail", length = 2000)
    private String detail;

    /** 结果：SUCCESS / FAIL */
    @Column(name = "result", nullable = false, length = 10)
    @Builder.Default
    private String result = "SUCCESS";

    @Column(name = "error_msg", length = 500)
    private String errorMsg;

    @Column(name = "client_ip", length = 64)
    private String clientIp;

    @Column(name = "user_agent", length = 300)
    private String userAgent;

    @Column(name = "created_at")
    private LocalDateTime createdAt;

    @PrePersist
    protected void onCreate() {
        if (createdAt == null) createdAt = LocalDateTime.now();
    }
}
