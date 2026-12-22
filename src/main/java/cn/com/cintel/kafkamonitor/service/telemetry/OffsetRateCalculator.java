package cn.com.cintel.kafkamonitor.service.telemetry;

import java.time.Duration;
import java.time.LocalDateTime;

/**
 * 纯 offset 速率计算：delta 与归一化与采集服务解耦，便于单测。
 *
 * <p>语义与原 collector 逐行一致：回退 / 首样本 → 0；间隔按实际秒数换算，
 * 间隔 ≤ 0 取 60 秒；结果单位为「条 / 分钟」。
 */
public final class OffsetRateCalculator {

    private OffsetRateCalculator() {
    }

    /**
     * offset 增量；previous 传负数表示首样本无基线，回退（delta < 0）同样归 0。
     */
    public static long delta(long current, long previous) {
        if (previous < 0) {
            return 0L;
        }
        long d = current - previous;
        return d < 0 ? 0L : d;
    }

    /** 把 delta 归一化为每分钟条数；delta <= 0 直接返回 0，间隔 ≤ 0 取 60 秒。 */
    public static double normalizeRate(long deltaBytes, LocalDateTime prevTime, LocalDateTime now) {
        if (deltaBytes <= 0) {
            return 0.0;
        }
        long seconds = Duration.between(prevTime, now).getSeconds();
        if (seconds <= 0) {
            seconds = 60L;
        }
        return deltaBytes * 60.0 / seconds;
    }
}
