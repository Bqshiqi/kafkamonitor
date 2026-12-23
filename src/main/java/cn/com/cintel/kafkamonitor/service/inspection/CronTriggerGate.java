package cn.com.cintel.kafkamonitor.service.inspection;

import org.springframework.scheduling.support.CronExpression;

import java.time.LocalDateTime;

/**
 * 巡检 cron 边界的纯状态机：显式输入状态与当前时刻，输出新状态与是否触发。
 *
 * <p>无 Spring bean、无 DB、无真实时钟依赖；{@code now} 由调用方通过注入的 {@link java.time.Clock}
 * 生成并传入。非法 cron 的 {@link IllegalArgumentException} 由调用方预校验并兜底，
 * 单飞与巡检执行副作用留在 {@code InspectionScheduleService}。
 */
public final class CronTriggerGate {

    /**
     * @param state       当前游标（null 或空状态视为首次启用）
     * @param cron        已校验的 cron 表达式
     * @param now         调用方按分钟对齐的当前时刻
     * @param pollSeconds 轮询间隔（秒），用于首次启用 / cron 变更时的基线回退
     */
    public Decision decide(CronState state, String cron, LocalDateTime now, int pollSeconds) {
        if (state == null || state.lastCron() == null || !state.lastCron().equals(cron)
                || state.lastTrigger() == null) {
            // 首次启用 / cron 变更：建立基线，避免立即补跑历史时间点
            return new Decision(new CronState(now.minusSeconds(pollSeconds), cron), false);
        }

        LocalDateTime next = CronExpression.parse(cron).next(state.lastTrigger());
        if (next != null && !next.isAfter(now)) {
            // 游标直接推进到当前时刻：丢弃巡检耗时期间错过的窗口
            return new Decision(new CronState(now, cron), true);
        }
        return new Decision(new CronState(state.lastTrigger(), cron), false);
    }

    /** 纯决策输出：新游标与是否应触发巡检。 */
    public record Decision(CronState nextState, boolean shouldTrigger) {
    }
}
