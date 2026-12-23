package cn.com.cintel.kafkamonitor.service.inspection;

import java.util.Map;

/**
 * 巡检指标窗口 typed 出口（ADR 0041）：三处手写窗口归约结果的统一容器。
 *
 * <p>纯 Java（仅标准库），无 Spring / DB / 时钟依赖；由 {@link MetricWindowReducer} 归约产出，
 * 供 {@link InspectionObservation} 与 {@link InspectionCheckPlanner} 消费。
 *
 * <p>严格区分「无数据」与「值为 0」：{@code topicPeakRates == null} 表示窗口无采集行，
 * 空 Map 或值为 0.0 表示有采集但速率为 0；{@code produceRateDrop / consumeRateDrop == null}
 * 表示历史行数不足（&lt; 2），0.0 表示峰值为 0 或当前速率等于峰值。
 */
public record InspectionMetricWindow(
        Map<String, Double> topicPeakRates,
        int distinctActiveRebalanceKeys,
        Double produceRateDrop,
        Double consumeRateDrop) {

    /** 无流量判定所取速率窗口（分钟） */
    public static final int TRAFFIC_WINDOW_MINUTES = 5;

    /** 速率突降所取历史窗口（小时） */
    public static final int RATE_WINDOW_HOURS = 2;

    /** 重平衡事件统计窗口（小时）：指标仅保留 24 小时，取 6 小时兼顾成本与召回 */
    public static final int REBALANCE_WINDOW_HOURS = 6;

    /** 窗口明细行：key 为维度键（topic 速率已剥离 {@code topic-} 前缀），value 为实测值。 */
    public record Sample(String key, Double value) {}
}
