package cn.com.cintel.kafkamonitor.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

/**
 * 角色（RBAC）
 */
@Entity
@Table(name = "sys_role")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Role {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /** 角色编码：ADMIN / OPERATOR / VIEWER 或自定义 */
    @Column(name = "role_code", nullable = false, unique = true, length = 50)
    private String roleCode;

    /** 角色名称 */
    @Column(name = "role_name", nullable = false, length = 100)
    private String roleName;

    /** 描述 */
    @Column(name = "description", length = 255)
    private String description;

    /** 是否内置角色（内置不可删除） */
    @Column(name = "builtin")
    @Builder.Default
    private Boolean builtin = false;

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
