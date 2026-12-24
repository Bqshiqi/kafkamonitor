package cn.com.cintel.kafkamonitor.security;

import jakarta.servlet.http.HttpServletRequest;

import java.util.List;
import java.util.Locale;

/**
 * 审计脱敏与客户端 IP 纯策略（无 Spring bean / 容器依赖的静态工具）。
 * 行为与迁移前的 AuditAspect.summarize / AuditService.clientIp 完全一致。
 */
public final class AuditSanitizer {

    /** 参数名中含这些关键字时，值做脱敏 */
    public static final List<String> SENSITIVE_KEYS = List.of(
            "password", "secret", "jaas", "ssl", "token", "config", "key");

    private static final String[] IP_HEADERS = {
            "X-Forwarded-For", "X-Real-IP", "Proxy-Client-IP", "WL-Proxy-Client-IP"};

    private AuditSanitizer() {}

    /** 子串匹配（保持原有语义，不做词边界优化） */
    public static boolean isSensitive(String name) {
        if (name == null) return false;
        String lower = name.toLowerCase(Locale.ROOT);
        return SENSITIVE_KEYS.stream().anyMatch(lower::contains);
    }

    /** 单值超过 200 字符时截断并追加省略号 */
    public static String truncateValue(String text) {
        return text.length() > 200 ? text.substring(0, 200) + "..." : text;
    }

    /** 整条摘要超过 1500 字符时硬截 */
    public static String truncateSummary(String s) {
        return s.length() > 1500 ? s.substring(0, 1500) : s;
    }

    /** 递归深度与 entry 上限，防止深层/超大 Map 拖慢审计切面 */
    private static final int MAX_DEPTH = 4;
    private static final int MAX_ENTRIES = 50;

    /** 汇总参数（脱敏 + 截断） */
    public static String summarize(String[] names, Object[] args) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < args.length; i++) {
            String name = names != null && i < names.length && names[i] != null ? names[i] : ("arg" + i);
            Object val = args[i];
            if (val == null) continue;
            if (val instanceof byte[] || val instanceof java.io.InputStream) continue;
            String text;
            if (isSensitive(name)) {
                text = "***";
            } else {
                text = truncateValue(renderValue(val, 0));
            }
            if (sb.length() > 0) sb.append(", ");
            sb.append(name).append('=').append(text);
        }
        return truncateSummary(sb.toString());
    }

    /** Map 值按 entry key 逐项脱敏；非 Map 值保持原字符串化语义。 */
    private static String renderValue(Object val, int depth) {
        if (!(val instanceof java.util.Map<?, ?> map)) return String.valueOf(val);
        if (depth >= MAX_DEPTH) return "{...}";
        StringBuilder sb = new StringBuilder("{");
        int count = 0;
        for (java.util.Map.Entry<?, ?> e : map.entrySet()) {
            if (count >= MAX_ENTRIES) {
                sb.append(", ...");
                break;
            }
            Object v = e.getValue();
            if (v == null || v instanceof byte[] || v instanceof java.io.InputStream) continue;
            if (count > 0) sb.append(", ");
            String key = String.valueOf(e.getKey());
            sb.append(key).append('=').append(isSensitive(key) ? "***" : renderValue(v, depth + 1));
            count++;
        }
        return sb.append('}').toString();
    }

    /** 按四头顺序取首个有效代理 IP，否则回退 remoteAddr */
    public static String clientIp(HttpServletRequest request) {
        for (String h : IP_HEADERS) {
            String v = request.getHeader(h);
            if (v != null && !v.isBlank() && !"unknown".equalsIgnoreCase(v)) {
                int comma = v.indexOf(',');
                return comma > 0 ? v.substring(0, comma).trim() : v.trim();
            }
        }
        return request.getRemoteAddr();
    }
}
