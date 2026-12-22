package cn.com.cintel.kafkamonitor.service.alert;

/**
 * 告警评估决策：纯结果对象，由 {@link AlertEvaluator} 产出，Engine 据此更新状态/落库/通知。
 *
 * <p>组件名使用 {@code needResolve} / {@code breachStarted} / {@code shouldDispatch}
 * 以避开同名静态工厂（{@code resolve()} / {@code startBreach()} / {@code dispatch()}）。
 * <ul>
 *   <li>{@code needResolve}：条件不满足，需恢复本轮不再命中的事件；</li>
 *   <li>{@code breachStarted}：首次命中，Engine 记录 breachStart=now，本轮不发事件；</li>
 *   <li>{@code firing}：已达持续时长，需写入/更新 FIRING 事件；</li>
 *   <li>{@code shouldDispatch}：在 firing 前提下是否外发通知（受 suppress 与冷却约束）。</li>
 * </ul>
 */
public record Decision(boolean needResolve,
                       boolean breachStarted,
                       boolean firing,
                       boolean shouldDispatch,
                       String reason) {

    public static Decision none() {
        return none("none");
    }

    public static Decision none(String reason) {
        return new Decision(false, false, false, false, reason);
    }

    public static Decision startBreach() {
        return new Decision(false, true, false, false, "breach_started");
    }

    public static Decision resolve() {
        return resolve("condition_not_met");
    }

    public static Decision resolve(String reason) {
        return new Decision(true, false, false, false, reason);
    }

    public static Decision fire(String reason, boolean dispatch) {
        return new Decision(false, false, true, dispatch, reason);
    }

    /** 便捷工厂：可外发通知的 firing。 */
    public static Decision dispatch(String reason) {
        return fire(reason, true);
    }
}
