package cn.com.cintel.kafkamonitor.service.consumption;

import java.time.Duration;

/** 消费轮询剩余预算纯核：与 Duration.ofMillis(timeoutMs - (now - startMs)) 等价（ADR 0070）。 */
public final class PollBudget {

    private PollBudget() {
    }

    /** 使用当前毫秒时钟计算剩余 poll 预算；非正值时调用方终止循环。 */
    public static Duration remaining(long startMs, long timeoutMs) {
        return remaining(startMs, timeoutMs, System.currentTimeMillis());
    }

    /** 注入 nowMs 的纯函数重载，便于确定性单测。 */
    public static Duration remaining(long startMs, long timeoutMs, long nowMs) {
        return Duration.ofMillis(timeoutMs - (nowMs - startMs));
    }
}
