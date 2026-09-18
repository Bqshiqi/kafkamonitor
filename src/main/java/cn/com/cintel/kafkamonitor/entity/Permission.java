package cn.com.cintel.kafkamonitor.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * 权限（RBAC，细粒度权限点）
 */
@Entity
@Table(name = "sys_permission")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Permission {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /** 权限编码，如 topic:delete */
    @Column(name = "perm_code", nullable = false, unique = true, length = 80)
    private String permCode;

    /** 权限名称 */
    @Column(name = "perm_name", nullable = false, length = 100)
    private String permName;

    /** 权限分组 */
    @Column(name = "perm_group", nullable = false, length = 50)
    private String permGroup;

    @Column(name = "create_time")
    private LocalDateTime createTime;

    @PrePersist
    protected void onCreate() {
        createTime = LocalDateTime.now();
    }
}
