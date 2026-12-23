package cn.com.cintel.kafkamonitor.security;

import java.io.Serial;
import java.io.Serializable;
import java.util.Map;

/**
 * Session 属性 "user" 的 typed 表示。
 * 新会话写入本 record；JDBC 持久化下的旧会话仍为 HashMap，由 {@link #from(Object)} 兼容解码。
 */
public record SessionUser(Long id, String username, String nickname) implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    /** 空会话用户：无 id、无用户名、无昵称 */
    public static SessionUser empty() {
        return new SessionUser(null, "", "");
    }

    /** 宽容解码：兼容 SessionUser 与旧 Map 形状，永不抛异常 */
    public static SessionUser from(Object raw) {
        if (raw == null) return empty();
        if (raw instanceof SessionUser su) return su;
        if (!(raw instanceof Map<?, ?> m)) return empty();
        try {
            Long id = null;
            Object rawId = m.get("id");
            if (rawId instanceof Number n) {
                id = n.longValue();
            } else if (rawId instanceof String s) {
                try {
                    id = Long.parseLong(s);
                } catch (NumberFormatException ignored) {
                    // 非法 id 字符串按缺失处理
                }
            }
            String username = str(m.get("username"));
            String nickname = str(m.get("nickname"));
            if (nickname.isEmpty()) nickname = username;
            return new SessionUser(id, username, nickname);
        } catch (Exception ignored) {
            return empty();
        }
    }

    public boolean isEmpty() {
        return id == null && isBlank(username) && isBlank(nickname);
    }

    private static String str(Object o) {
        return o == null ? "" : String.valueOf(o);
    }

    private static boolean isBlank(String s) {
        return s == null || s.isEmpty();
    }
}
