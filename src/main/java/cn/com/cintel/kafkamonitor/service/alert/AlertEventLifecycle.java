package cn.com.cintel.kafkamonitor.service.alert;

import cn.com.cintel.kafkamonitor.entity.AlertEvent;

import java.time.LocalDateTime;

/**
 * 告警事件生命周期与静默/保留时钟（纯 Java，不依赖 Spring、DB 或真实时钟）。
 *
 * <p>收口事件状态字面量、恢复写入、静默窗口判定、静默时长上限与已恢复事件保留天数；
 * 所有时间均由调用方传入（生产侧通过注入的 {@link java.time.Clock} 读取），便于固定时钟单测。
 */
public final class AlertEventLifecycle {

    private AlertEventLifecycle() {
    }

    /** 事件状态：触发中 / 已恢复（与 alert_event.status 契约一致） */
    public static final String FIRING = "FIRING";
    public static final String RESOLVED = "RESOLVED";

    /** 已恢复告警事件保留天数（与手动清理、每日自动清理口径一致） */
    public static final int RESOLVED_RETENTION_DAYS = 7;

    /** 静默时长上限（分钟）：7 天 */
    public static final long MAX_SILENCE_MINUTES = 7L * 24 * 60;

    /** 将事件置为已恢复并写入恢复时刻（与原两处恢复逻辑逐字段一致） */
    public static void resolve(AlertEvent event, LocalDateTime now) {
        event.setStatus(RESOLVED);
        event.setResolvedAt(now);
    }

    /** 静默窗口是否尚未到期：null 表示未静默；精确到期时刻视为已结束（不静默） */
    public static boolean isSilenced(LocalDateTime silenceUntil, LocalDateTime now) {
        return silenceUntil != null && silenceUntil.isAfter(now);
    }

    /** 静默时长是否合法：1 分钟 ~ 7 天 */
    public static boolean isValidSilenceMinutes(long minutes) {
        return minutes > 0 && minutes <= MAX_SILENCE_MINUTES;
    }

    /** 依据当前时刻与分钟数计算静默到期时刻 */
    public static LocalDateTime silenceUntil(LocalDateTime now, long minutes) {
        return now.plusMinutes(minutes);
    }

    /** 已恢复事件的清理水位：now - 7 天 */
    public static LocalDateTime retentionCutoff(LocalDateTime now) {
        return now.minusDays(RESOLVED_RETENTION_DAYS);
    }
}
