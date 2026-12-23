package cn.com.cintel.kafkamonitor.service.inspection;

import java.time.LocalDateTime;

/**
 * 巡检 cron 触发游标（不可变纯 Java 状态）。
 *
 * <p>{@code lastTrigger} 为最近一次已处理的触发点，{@code lastCron} 为上次使用的 cron 表达式；
 * 二者均由 {@link CronTriggerGate} 以新值返回，服务侧只整体替换，不原地修改。
 */
public record CronState(LocalDateTime lastTrigger, String lastCron) {

    /** 空状态：首次启用或开关关闭时重置基线。 */
    public static CronState empty() {
        return new CronState(null, null);
    }
}
