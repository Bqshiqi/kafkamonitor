package cn.com.cintel.kafkamonitor.service.inspection;

import cn.com.cintel.kafkamonitor.service.inspection.InspectionMetricWindow.Sample;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 巡检指标窗口归约 seam（ADR 0041）：纯静态、无 Spring / DB / 时钟依赖，仅标准库。
 *
 * <p>统一「无数据」与「值为 0」的判别：{@link #maxByKey} 无行返回 null（无数据），
 * {@link #distinctActiveKeys} 只统计值 &gt; 0 的非空 key，{@link #peakDropPercent} 行数 &lt; 2 返回 null
 * （历史数据不足）；返回值与消息文案沿用原手写归约口径，不做评分或阈值判定。
 */
public final class MetricWindowReducer {

    private MetricWindowReducer() {}

    /** 同 key 取最大实测值（null 值按 0.0 参与）；null key 跳过；无行返回 null。 */
    public static Map<String, Double> maxByKey(List<Sample> rows) {
        if (rows == null || rows.isEmpty()) return null;
        Map<String, Double> built = new HashMap<>();
        for (Sample s : rows) {
            if (s == null || s.key() == null) continue;
            double v = s.value() == null ? 0.0 : s.value();
            built.merge(s.key(), v, Math::max);
        }
        return built;
    }

    /** 窗口内值 &gt; 0 的不同非空 key 数（稀疏事件统计）；无数据返回 0。 */
    public static int distinctActiveKeys(List<Sample> rows) {
        if (rows == null || rows.isEmpty()) return 0;
        Set<String> keys = new HashSet<>();
        for (Sample s : rows) {
            if (s == null || s.key() == null || s.value() == null || s.value() <= 0.0) continue;
            keys.add(s.key());
        }
        return keys.size();
    }

    /** 与窗口峰值比较的下降幅度（%）；行数 &lt; 2 返回 null，峰值为 0 返回 0.0。 */
    public static Double peakDropPercent(List<Sample> rows) {
        if (rows == null || rows.size() < 2) return null;
        double peak = 0.0;
        for (Sample s : rows) {
            if (s != null && s.value() != null) peak = Math.max(peak, s.value());
        }
        if (peak <= 0) return 0.0;
        Double current = rows.get(rows.size() - 1).value();
        double cur = current == null ? 0.0 : current;
        return Math.max(0.0, (peak - cur) * 100.0 / peak);
    }

    /** 一次归约出巡检所需的 typed 窗口出口。 */
    public static InspectionMetricWindow reduce(List<Sample> topicRateRows,
                                                List<Sample> rebalanceRows,
                                                List<Sample> produceRows,
                                                List<Sample> consumeRows) {
        return new InspectionMetricWindow(maxByKey(topicRateRows), distinctActiveKeys(rebalanceRows),
                peakDropPercent(produceRows), peakDropPercent(consumeRows));
    }
}
