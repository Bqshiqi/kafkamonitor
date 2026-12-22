package cn.com.cintel.kafkamonitor.service.consumption;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 骤降检测的单个 Topic × 消费者组判定结果（typed）。
 *
 * <p>{@link #toMap()} 是唯一对外投影点，字段名与值严格遵守原 declineReport
 * 的 item 契约（8 字段），供 Controller / 前端 / 告警引擎读取，契约不变。
 */
public record DeclineHit(String topicName,
                         String groupId,
                         long current,
                         double baseline,
                         double dropPercent,
                         int coveredHours,
                         boolean detectCovered,
                         String status) {

    public Map<String, Object> toMap() {
        Map<String, Object> item = new LinkedHashMap<>();
        item.put("topicName", topicName);
        item.put("groupId", groupId);
        item.put("current", current);
        item.put("baseline", baseline);
        item.put("dropPercent", dropPercent);
        item.put("coveredHours", coveredHours);
        item.put("detectCovered", detectCovered);
        item.put("status", status);
        return item;
    }
}
