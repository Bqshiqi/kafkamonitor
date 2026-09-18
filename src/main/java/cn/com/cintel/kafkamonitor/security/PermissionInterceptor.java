package cn.com.cintel.kafkamonitor.security;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.servlet.http.HttpSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.HandlerInterceptor;

import java.util.Map;
import java.util.Set;

/**
 * 权限拦截器：
 * <ul>
 *   <li>标注了 {@link RequirePermission} 的方法/类：校验当前用户是否具备对应权限；</li>
 *   <li>未标注的 {@code /api} 写方法（POST/PUT/DELETE/PATCH）：默认拒绝，避免漏标导致越权。</li>
 * </ul>
 * API 请求返回 403 JSON；页面请求重定向到集群总览。
 */
@Component
public class PermissionInterceptor implements HandlerInterceptor {

    private static final Logger log = LoggerFactory.getLogger(PermissionInterceptor.class);

    private final PermissionService permissionService;

    public PermissionInterceptor(PermissionService permissionService) {
        this.permissionService = permissionService;
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) throws Exception {
        if (!(handler instanceof HandlerMethod hm)) return true;

        String path = request.getRequestURI();
        boolean isApi = path.startsWith("/api/");

        RequirePermission ann = hm.getMethodAnnotation(RequirePermission.class);
        if (ann == null) ann = hm.getBeanType().getAnnotation(RequirePermission.class);

        // 默认拒绝：/api 下未标注权限的写方法一律拒绝
        if (ann == null) {
            if (isApi && isWrite(request.getMethod())) {
                log.warn("未授权的写接口被拒绝: {} {}", request.getMethod(), path);
                deny(response, isApi, "接口未授权");
                return false;
            }
            return true;
        }

        Long userId = currentUserId(request);
        if (userId == null) {
            deny(response, isApi, "未登录，请先登录");
            return false;
        }

        Set<String> perms = permissionService.permissionsOf(userId);
        for (String need : ann.value()) {
            if (!perms.contains(need)) {
                log.warn("权限不足: user={} need={} path={} {}", userId, need, request.getMethod(), path);
                deny(response, isApi, "无权限执行该操作");
                return false;
            }
        }
        return true;
    }

    private boolean isWrite(String method) {
        return "POST".equalsIgnoreCase(method) || "PUT".equalsIgnoreCase(method)
                || "DELETE".equalsIgnoreCase(method) || "PATCH".equalsIgnoreCase(method);
    }

    @SuppressWarnings("unchecked")
    private Long currentUserId(HttpServletRequest request) {
        HttpSession session = request.getSession(false);
        if (session == null) return null;
        Object obj = session.getAttribute("user");
        if (obj instanceof Map<?, ?> map) {
            Object id = map.get("id");
            if (id instanceof Number n) return n.longValue();
            if (id != null) {
                try { return Long.parseLong(String.valueOf(id)); } catch (NumberFormatException ignored) {}
            }
        }
        return null;
    }

    private void deny(HttpServletResponse response, boolean isApi, String message) throws Exception {
        if (isApi) {
            response.setStatus(403);
            response.setContentType("application/json;charset=UTF-8");
            response.getWriter().write("{\"success\":false,\"error\":\"" + message + "\"}");
        } else {
            response.sendRedirect("/page/overview?forbidden=1");
        }
    }
}
