package cn.com.cintel.kafkamonitor.service.consumption;

import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 生产 vs 消费对比的 typed 结果。
 *
 * <p>{@link #toMap()} 按原 compare 的 11 个 put 顺序投影，字段名/值不变。
 */
public record CompareResult(String clusterName,
                            String topicName,
                            String granularity,
                            LocalDateTime from,
                            LocalDateTime to,
                            List<String> buckets,
                            List<Long> consumeTotals,
                            List<Long> produceTotals,
                            long consumeGrandTotal,
                            long produceGrandTotal,
                            List<String> groups) {

    public Map<String, Object> toMap() {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("clusterName", clusterName);
        data.put("topicName", topicName);
        data.put("granularity", granularity);
        data.put("from", from);
        data.put("to", to);
        data.put("buckets", buckets);
        data.put("consumeTotals", consumeTotals);
        data.put("produceTotals", produceTotals);
        data.put("consumeGrandTotal", consumeGrandTotal);
        data.put("produceGrandTotal", produceGrandTotal);
        data.put("groups", groups);
        return data;
    }
}
