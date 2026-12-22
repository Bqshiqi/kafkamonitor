package cn.com.cintel.kafkamonitor.service.telemetry;

import lombok.Builder;
import lombok.Data;

import java.util.Map;

/**
 * 性能指标 typed 样本：collector 从 {@code getPerformanceMetrics} 的嵌套 data 中解码。
 *
 * <p>字段保留 {@link Double} 包装类型：非 Number / 缺键时为 null，collector 维持原
 * 「仅 Number 落库」的跳过语义；null 或 success!=true → 空样本。
 */
@Data
@Builder
public class PerformanceSample {

    private Double requestLatencyAvg;
    private Double requestLatencyMax;
    private Double ioRatio;
    private Double ioWaitRatio;
    private Double connectionCount;
    private Double connectionCreationRate;
    private boolean success;

    public boolean isEmpty() {
        return !success;
    }

    /** 从性能结果 Map 统一弱转解码；null / success!=true / data 非 Map → 空样本。 */
    public static PerformanceSample fromMap(Map<String, Object> result) {
        if (result == null || !Boolean.TRUE.equals(result.get("success"))) {
            return PerformanceSample.builder().success(false).build();
        }
        Object dataObj = result.get("data");
        if (!(dataObj instanceof Map<?, ?> data)) {
            return PerformanceSample.builder().success(false).build();
        }
        return PerformanceSample.builder()
                .requestLatencyAvg(dbl(data.get("requestLatencyAvg")))
                .requestLatencyMax(dbl(data.get("requestLatencyMax")))
                .ioRatio(dbl(data.get("ioRatio")))
                .ioWaitRatio(dbl(data.get("ioWaitRatio")))
                .connectionCount(dbl(data.get("connectionCount")))
                .connectionCreationRate(dbl(data.get("connectionCreationRate")))
                .success(true)
                .build();
    }

    private static Double dbl(Object o) {
        return o instanceof Number n ? n.doubleValue() : null;
    }
}
