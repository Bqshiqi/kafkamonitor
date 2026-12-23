package cn.com.cintel.kafkamonitor.security;

import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * 审计切面：拦截 {@link Audit} 注解的方法，成功后记录 SUCCESS，抛异常时记录 FAIL。
 */
@Aspect
@Component
public class AuditAspect {

    /** 作为资源标识优先取用的参数名 */
    private static final List<String> KEY_PARAM_NAMES = List.of(
            "topicName", "groupId", "connectName", "roleCode", "name", "id");

    private final AuditService auditService;

    public AuditAspect(AuditService auditService) {
        this.auditService = auditService;
    }

    @Around("@annotation(audit)")
    public Object around(ProceedingJoinPoint pjp, Audit audit) throws Throwable {
        try {
            Object result = pjp.proceed();
            auditService.log(audit.action(), audit.resourceType(),
                    resolveResourceKey(pjp), resolveCluster(pjp), summarize(pjp), "SUCCESS", null);
            return result;
        } catch (Throwable t) {
            auditService.log(audit.action(), audit.resourceType(),
                    resolveResourceKey(pjp), resolveCluster(pjp), summarize(pjp), "FAIL", t.getMessage());
            throw t;
        }
    }

    /** 汇总参数（脱敏 + 截断） */
    private String summarize(ProceedingJoinPoint pjp) {
        return AuditSanitizer.summarize(paramNames(pjp), pjp.getArgs());
    }

    private String[] paramNames(ProceedingJoinPoint pjp) {
        MethodSignature sig = (MethodSignature) pjp.getSignature();
        String[] names = sig.getParameterNames();
        return names != null ? names : new String[0];
    }

    private String resolveCluster(ProceedingJoinPoint pjp) {
        return valueOf(pjp, "clusterName");
    }

    private String resolveResourceKey(ProceedingJoinPoint pjp) {
        String[] names = paramNames(pjp);
        Object[] args = pjp.getArgs();
        for (String want : KEY_PARAM_NAMES) {
            for (int i = 0; i < names.length && i < args.length; i++) {
                if (want.equals(names[i]) && args[i] != null && !(args[i] instanceof java.util.Map)) {
                    return String.valueOf(args[i]);
                }
            }
        }
        return null;
    }

    private String valueOf(ProceedingJoinPoint pjp, String paramName) {
        String[] names = paramNames(pjp);
        Object[] args = pjp.getArgs();
        for (int i = 0; i < names.length && i < args.length; i++) {
            if (paramName.equals(names[i]) && args[i] != null) return String.valueOf(args[i]);
        }
        return null;
    }
}
