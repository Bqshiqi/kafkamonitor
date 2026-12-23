package cn.com.cintel.kafkamonitor.security;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * 路径准入与未认证/无权限响应载荷的单一真源（纯 Java，仅依赖 JDK）。
 *
 * <p>收口 {@code WebMvcConfig} 的拦截器路径清单、{@code LoginInterceptor} 的公开路径判定、
 * {@code PermissionInterceptor} 的 API 分类/写方法默认拒绝/403 载荷构造，以及
 * {@code PageController} 受保护页面的权限码。仅搬运既有规则，不改变任何路径的允许/拒绝结果。
 */
public final class RouteAccessPolicy {

    private RouteAccessPolicy() {
    }

    public static final String API_PREFIX = "/api/";
    public static final String AUTH_API_PREFIX = "/api/auth/";
    public static final String LOGIN_PATH = "/login";
    public static final String API_LOGIN_PATH = "/api/auth/login";
    public static final String API_LOGOUT_PATH = "/api/auth/logout";
    public static final String LOGIN_REDIRECT = "/login";
    public static final String FORBIDDEN_REDIRECT = "/page/overview?forbidden=1";
    public static final String JSON_CONTENT_TYPE = "application/json;charset=UTF-8";

    public static final String MSG_UNAUTHENTICATED = "未登录，请先登录";
    public static final String MSG_UNANNOTATED_WRITE = "接口未授权";
    public static final String MSG_PERMISSION_DENIED = "无权限执行该操作";

    /** 受权限拦截器覆盖的页面路径（与 PageController 的 @RequirePermission 一一对应） */
    public static final String PAGE_USERS = "/page/users";
    public static final String PAGE_ROLES = "/page/roles";
    public static final String PAGE_AUDIT = "/page/audit";
    public static final String PAGE_INSPECTION_REPORT = "/page/inspection-report";
    public static final String PAGE_CONSUMPTION_STAT = "/page/consumption-stat";
    public static final String PAGE_ACL = "/page/acl";
    public static final String PAGE_CLUSTER_CONFIG = "/page/cluster-config";

    /** 各受保护页面的权限码（供 PageController 注解引用，保持与原注解一致） */
    public static final String PAGE_PERM_CLUSTER_CONFIG = PermCodes.CLUSTER_MANAGE;
    public static final String PAGE_PERM_ACL = PermCodes.ACL_VIEW;
    public static final String PAGE_PERM_INSPECTION_REPORT = PermCodes.INSPECTION_VIEW;
    public static final String PAGE_PERM_CONSUMPTION_STAT = PermCodes.CONSUMPTION_VIEW;
    public static final String PAGE_PERM_USERS = PermCodes.USER_MANAGE;
    public static final String PAGE_PERM_ROLES = PermCodes.ROLE_MANAGE;
    public static final String PAGE_PERM_AUDIT = PermCodes.AUDIT_VIEW;

    private static final List<String> PROTECTED_PAGE_PATHS = List.of(
            PAGE_USERS, PAGE_ROLES, PAGE_AUDIT, PAGE_INSPECTION_REPORT,
            PAGE_CONSUMPTION_STAT, PAGE_ACL, PAGE_CLUSTER_CONFIG);

    private static final Map<String, String> PAGE_PERMISSIONS = Map.of(
            PAGE_CLUSTER_CONFIG, PAGE_PERM_CLUSTER_CONFIG,
            PAGE_ACL, PAGE_PERM_ACL,
            PAGE_INSPECTION_REPORT, PAGE_PERM_INSPECTION_REPORT,
            PAGE_CONSUMPTION_STAT, PAGE_PERM_CONSUMPTION_STAT,
            PAGE_USERS, PAGE_PERM_USERS,
            PAGE_ROLES, PAGE_PERM_ROLES,
            PAGE_AUDIT, PAGE_PERM_AUDIT);

    private static final List<String> LOGIN_EXCLUDED_PATTERNS = List.of(
            "/login", "/api/auth/**", "/css/**", "/js/**", "/images/**",
            "/favicon.ico", "/error", "/h2-console/**");

    private static final List<String> PERMISSION_EXCLUDED_PATTERNS = List.of("/api/auth/**");

    /** 登录页与认证接口（LoginInterceptor 内直放，与 WebMvcConfig 排除项共同保证公开） */
    public static boolean isPublicLoginPath(String path) {
        return LOGIN_PATH.equals(path) || API_LOGIN_PATH.equals(path) || API_LOGOUT_PATH.equals(path);
    }

    /** 静态资源与错误路径前缀 */
    public static boolean isStaticResource(String path) {
        return path.startsWith("/css/") || path.startsWith("/js/") || path.startsWith("/images/")
                || path.startsWith("/favicon.ico") || path.startsWith("/error");
    }

    public static boolean isApi(String path) {
        return path.startsWith(API_PREFIX);
    }

    public static boolean isAuthApi(String path) {
        return path.startsWith(AUTH_API_PREFIX);
    }

    /** 未标注 @RequirePermission 时默认拒绝的写方法 */
    public static boolean isWriteMethod(String method) {
        return "POST".equalsIgnoreCase(method) || "PUT".equalsIgnoreCase(method)
                || "DELETE".equalsIgnoreCase(method) || "PATCH".equalsIgnoreCase(method);
    }

    /** 受保护页面的权限码；非受保护页面返回 null */
    public static String requiredPagePermission(String path) {
        return PAGE_PERMISSIONS.get(path);
    }

    public static List<String> loginExcludedPatterns() {
        return LOGIN_EXCLUDED_PATTERNS;
    }

    /** 权限拦截器覆盖路径：API + 受保护页面；不扩张到 /**，以完全保留原授权边界 */
    public static List<String> permissionPathPatterns() {
        List<String> patterns = new ArrayList<>();
        patterns.add("/api/**");
        patterns.addAll(PROTECTED_PAGE_PATHS);
        return List.copyOf(patterns);
    }

    public static List<String> permissionExcludedPatterns() {
        return PERMISSION_EXCLUDED_PATTERNS;
    }

    /** 构造与迁移前逐字节一致的未转义安全 JSON 错误载荷 */
    public static String errorJson(String message) {
        StringBuilder sb = new StringBuilder("{\"success\":false,\"error\":\"");
        for (int i = 0; i < message.length(); i++) {
            char c = message.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                default -> {
                    if (c < 0x20) sb.append(String.format("\\u%04x", (int) c));
                    else sb.append(c);
                }
            }
        }
        return sb.append("\"}").toString();
    }

    /** 拒绝决策：API 返回 JSON 状态码，页面请求重定向 */
    public record Denial(int status, String body, String redirectUrl) {
        public boolean isJson() {
            return body != null;
        }
    }

    public static Denial unauthenticated(boolean isApi) {
        return isApi
                ? new Denial(401, errorJson(MSG_UNAUTHENTICATED), null)
                : new Denial(302, null, LOGIN_REDIRECT);
    }

    public static Denial forbidden(boolean isApi, String message) {
        return isApi
                ? new Denial(403, errorJson(message), null)
                : new Denial(302, null, FORBIDDEN_REDIRECT);
    }
}
