package cn.com.cintel.kafkamonitor.common;

/**
 * Throwable cause 链统一遍历 seam（纯 Java，无 Spring / DB 依赖，仅搬不改）。
 *
 * <p>统一自环保护（{@code getCause() == self}）：既避免无限循环，也避免自环时误取自身为根因。
 * 各调用点的 fallback 策略与异常文案保持原样，由调用方显式传入。
 */
public final class ThrowableChain {

    private ThrowableChain() {}

    /** 沿 cause 链取最底层异常（含自环保护） */
    public static Throwable root(Throwable t) {
        if (t == null) return null;
        Throwable current = t;
        while (current.getCause() != null && current.getCause() != current) {
            current = current.getCause();
        }
        return current;
    }

    /** 取最底层异常的消息；为 null 时返回调用方给定的 fallback */
    public static String rootMessage(Throwable t, String fallback) {
        return rootMessage(t, fallback, false);
    }

    /** 取最底层异常的消息；为 null（或开启 {@code fallbackOnBlank} 时为空白）时返回 fallback */
    public static String rootMessage(Throwable t, String fallback, boolean fallbackOnBlank) {
        Throwable r = root(t);
        String msg = r == null ? null : r.getMessage();
        return (msg == null || (fallbackOnBlank && msg.isBlank())) ? fallback : msg;
    }

    /** 沿 cause 链判断是否存在指定类型的异常（含自环保护） */
    public static boolean contains(Throwable t, Class<? extends Throwable> type) {
        Throwable current = t;
        while (current != null) {
            if (type.isInstance(current)) return true;
            if (current.getCause() == current) break;
            current = current.getCause();
        }
        return false;
    }
}
