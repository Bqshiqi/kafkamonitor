package cn.com.cintel.kafkamonitor.service.alert;

import java.util.Map;

/**
 * 告警静默请求 body 的 typed 解码 seam（ADR 0055）：与 ADR-0032 / ADR-0051 同构，
 * 把 Map 弱转收敛到无 Spring / DB 依赖的纯 Java 类，Controller 仅做仓储与响应。
 *
 * <p>保留缺省 60 分钟、非法 minutes 回退与 reason 空白处理语义；
 * 时长合法性校验仍委托 {@link AlertEventLifecycle#isValidSilenceMinutes(long)}（ADR-0045）。
 */
public final class SilenceRequestCodec {

    /** body 未提供 minutes 或 minutes 非数字时的缺省时长（分钟） */
    public static final long DEFAULT_MINUTES = 60L;

    private SilenceRequestCodec() {
    }

    /** 解码后的静默请求 */
    public record SilenceRequest(long minutes, String reason) {
    }

    /** 将请求 body 解码为 typed request；不校验时长范围（由 AlertEventLifecycle 负责）。 */
    public static SilenceRequest decode(Map<String, Object> body) {
        long minutes = DEFAULT_MINUTES;
        String reason = null;
        if (body != null) {
            Object minutesValue = body.get("minutes");
            if (minutesValue != null) {
                try {
                    minutes = Long.parseLong(String.valueOf(minutesValue).trim());
                } catch (NumberFormatException ignored) {
                    // 保持默认 60 分钟
                }
            }
            Object reasonValue = body.get("reason");
            if (reasonValue != null && !String.valueOf(reasonValue).isBlank()) {
                reason = String.valueOf(reasonValue).trim();
            }
        }
        return new SilenceRequest(minutes, reason);
    }
}
