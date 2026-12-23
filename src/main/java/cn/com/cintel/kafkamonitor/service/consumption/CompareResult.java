package cn.com.cintel.kafkamonitor.service.consumption;

import cn.com.cintel.kafkamonitor.dto.ConsumptionStatResult;

import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 生产 vs 消费对比的 typed 结果。
 *
 * <p>{@link #of} 由同一时间桶计划下的消费/生产两侧查询结果组装；
 * {@link #toMap()} 按原 compare 的 11 个 put 顺序投影，字段名/值不变。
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

    /** 由共用同一 BucketPlan 的消费/生产查询结果组装对比结果（不读时钟、不取数）。 */
    public static CompareResult of(ConsumptionStatResult consume, ConsumptionStatResult produce) {
        return new CompareResult(consume.getClusterName(), consume.getTopicName(),
                consume.getGranularity(), consume.getFrom(), consume.getTo(), consume.getBuckets(),
                consume.getTotals(), produce.getTotals(),
                consume.getGrandTotal(), produce.getGrandTotal(), consume.getGroups());
    }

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
