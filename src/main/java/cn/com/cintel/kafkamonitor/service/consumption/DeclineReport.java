package cn.com.cintel.kafkamonitor.service.consumption;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 骤降检测报告的 typed 结果（外层字段 + items/all）。
 *
 * <p>{@link #toMap()} 按原 declineReport 的 10 个外层 put 顺序投影；
 * hitCount / checkedCount 由 items / all 大小派生，与原来一致。
 */
public record DeclineReport(String clusterName,
                            String topicName,
                            String detectHour,
                            String baselineFrom,
                            int baselineHours,
                            double threshold,
                            long minBaseline,
                            List<DeclineHit> items,
                            List<DeclineHit> all) {

    public Map<String, Object> toMap() {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("clusterName", clusterName);
        data.put("topicName", topicName);
        data.put("detectHour", detectHour);
        data.put("baselineFrom", baselineFrom);
        data.put("baselineHours", baselineHours);
        data.put("threshold", threshold);
        data.put("minBaseline", minBaseline);
        data.put("hitCount", items.size());
        data.put("checkedCount", all.size());
        data.put("items", items.stream().map(DeclineHit::toMap).collect(java.util.stream.Collectors.toList()));
        data.put("all", all.stream().map(DeclineHit::toMap).collect(java.util.stream.Collectors.toList()));
        return data;
    }
}
