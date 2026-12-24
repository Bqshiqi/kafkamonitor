package cn.com.cintel.kafkamonitor.security;

import cn.com.cintel.kafkamonitor.entity.AuditLog;
import cn.com.cintel.kafkamonitor.repository.AuditLogRepository;
import cn.com.cintel.kafkamonitor.service.RetentionCutoff;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

import java.time.Clock;
import java.time.LocalDateTime;

/**
 * 审计日志写入服务：自动补全当前用户、IP、User-Agent，并定期清理过期日志。
 */
@Service
public class AuditService {

    private static final Logger log = LoggerFactory.getLogger(AuditService.class);

    private final AuditLogRepository auditLogRepository;
    private final Clock clock;

    /** 审计日志保留天数 */
    @Value("${security.audit.retention-days:180}")
    private int retentionDays = 180;

    @Autowired
    public AuditService(AuditLogRepository auditLogRepository) {
        this(auditLogRepository, Clock.systemDefaultZone());
    }

    /** 测试入口：注入固定 Clock 使保留期清理水位可测。 */
    public AuditService(AuditLogRepository auditLogRepository, Clock clock) {
        this.auditLogRepository = auditLogRepository;
        this.clock = clock;
    }

    /** 从当前会话自动解析用户后写入 */
    public void log(String action, String resourceType, String resourceKey, String clusterName,
                    String detail, String result, String errorMsg) {
        Long userId = null;
        String username = null;
        HttpServletRequest request = currentRequest();
        if (request != null) {
            HttpSession session = request.getSession(false);
            if (session != null) {
                SessionUser u = SessionUser.from(session.getAttribute("user"));
                if (!u.isEmpty()) {
                    userId = u.id();
                    username = u.username().isEmpty() ? null : u.username();
                }
            }
        }
        logAs(userId, username, action, resourceType, resourceKey, clusterName, detail, result, errorMsg);
    }

    /** 显式指定用户（用于登录等尚未建立会话的场景） */
    public void logAs(Long userId, String username, String action, String resourceType, String resourceKey,
                      String clusterName, String detail, String result, String errorMsg) {
        try {
            AuditLog.AuditLogBuilder b = AuditLog.builder()
                    .userId(userId)
                    .username(truncate(username, 50))
                    .action(action)
                    .resourceType(emptyToNull(resourceType))
                    .resourceKey(truncate(resourceKey, 200))
                    .clusterName(truncate(clusterName, 100))
                    .detail(truncate(detail, 2000))
                    .result(result == null ? "SUCCESS" : result)
                    .errorMsg(truncate(errorMsg, 500));

            HttpServletRequest request = currentRequest();
            if (request != null) {
                b.clientIp(AuditSanitizer.clientIp(request));
                b.userAgent(truncate(request.getHeader("User-Agent"), 300));
            }
            auditLogRepository.save(b.build());
        } catch (Exception e) {
            log.warn("写入审计日志失败: {}", e.getMessage());
        }
    }

    /** 每天清理超过保留期的审计日志 */
    @Scheduled(fixedDelay = 24 * 60 * 60 * 1000L, initialDelay = 120000)
    @Transactional
    public void cleanupExpired() {
        try {
            auditLogRepository.deleteByCreatedAtBefore(
                    RetentionCutoff.rollingCutoff(LocalDateTime.now(clock), retentionDays));
        } catch (Exception e) {
            log.warn("清理审计日志失败: {}", e.getMessage());
        }
    }

    private HttpServletRequest currentRequest() {
        try {
            var attrs = RequestContextHolder.getRequestAttributes();
            if (attrs instanceof ServletRequestAttributes sra) return sra.getRequest();
        } catch (Exception ignored) {}
        return null;
    }

    private String emptyToNull(String s) {
        return (s == null || s.isBlank()) ? null : s;
    }

    private String truncate(String s, int max) {
        if (s == null) return null;
        return s.length() > max ? s.substring(0, max) : s;
    }
}
