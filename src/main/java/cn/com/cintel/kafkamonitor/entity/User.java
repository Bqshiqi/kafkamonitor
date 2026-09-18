package cn.com.cintel.kafkamonitor.entity;

import com.fasterxml.jackson.annotation.JsonIgnore;
import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Entity
@Table(name = "sys_user")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class User {
    
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    
    @Column(nullable = false, unique = true, length = 50)
    private String username;
    
    @JsonIgnore
    @Column(nullable = false, length = 200)
    private String password;
    
    @Column(length = 100)
    private String nickname;
    
    @Column(nullable = false)
    @Builder.Default
    private Boolean enabled = true;

    /** 连续登录失败次数 */
    @Column(name = "failed_attempts", nullable = false)
    @Builder.Default
    private Integer failedAttempts = 0;

    /** 锁定截止时间 */
    @Column(name = "locked_until")
    private LocalDateTime lockedUntil;

    /** 最近登录时间 */
    @Column(name = "last_login_time")
    private LocalDateTime lastLoginTime;

    /** 最近登录 IP */
    @Column(name = "last_login_ip", length = 64)
    private String lastLoginIp;

    /** 密码最近修改时间 */
    @Column(name = "password_updated_at")
    private LocalDateTime passwordUpdatedAt;

    /** 是否需要强制修改密码（管理员重置后置为 true） */
    @Column(name = "must_change_password", nullable = false)
    @Builder.Default
    private Boolean mustChangePassword = false;
    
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
