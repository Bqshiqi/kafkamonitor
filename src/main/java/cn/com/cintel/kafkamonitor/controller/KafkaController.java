package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.dto.*;
import cn.com.cintel.kafkamonitor.security.Audit;
import cn.com.cintel.kafkamonitor.security.PermCodes;
import cn.com.cintel.kafkamonitor.security.RequirePermission;
import cn.com.cintel.kafkamonitor.service.KafkaClusterManager;
import cn.com.cintel.kafkamonitor.service.KafkaMessageService;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.web.bind.annotation.*;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

@RestController
@RequestMapping("/api/kafka")
@CrossOrigin(origins = "*")
public class KafkaController {
    
    private final KafkaClusterManager clusterManager;
    private final KafkaMessageService messageService;
    
    public KafkaController(KafkaClusterManager clusterManager, KafkaMessageService messageService) {
        this.clusterManager = clusterManager;
        this.messageService = messageService;
    }
    
    // ==================== 集群管理 ====================
    
    /**
     * 获取集群节点列表
     */
    @GetMapping("/{clusterName}/brokers")
    public Map<String, Object> getBrokers(@PathVariable String clusterName) {
        Map<String, Object> response = new HashMap<>();
        try {
            List<BrokerInfo> brokers = clusterManager.getBrokers(clusterName);
            response.put("success", true);
            response.put("data", brokers);
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }
    
    /**
     * 更新Broker配置
     */ 
    @RequirePermission(PermCodes.PARTITION_MANAGE)
    @Audit(action = "BROKER_CONFIG_UPDATE", resourceType = "BROKER")
    @PostMapping("/{clusterName}/brokers/{brokerId}/config")
    public Map<String, Object> updateBrokerConfig(
            @PathVariable String clusterName,
            @PathVariable int brokerId,
            @RequestBody Map<String, String> configs) {
        Map<String, Object> response = new HashMap<>();
        try {
            clusterManager.updateBrokerConfig(clusterName, brokerId, configs);
            response.put("success", true);
            response.put("message", "Broker configuration updated successfully");
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }
    
    // ==================== Topic管理 ====================
    
    /**
     * 获取 Topic 名称列表（供下拉框使用，从 MySQL 读取）
     */
    @GetMapping("/{clusterName}/topic-names")
    public Map<String, Object> getTopicNames(@PathVariable String clusterName) {
        Map<String, Object> response = new HashMap<>();
        try {
            List<String> names = clusterManager.getTopicNamesFromDb(clusterName);
            response.put("success", true);
            response.put("data", names);
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }
    
    /**
     * 获取所有Topic列表
     */
    @GetMapping("/{clusterName}/topics")
    public Map<String, Object> listTopics(
            @PathVariable String clusterName,
            @RequestParam(defaultValue = "false") boolean includeInternal) {
        Map<String, Object> response = new HashMap<>();
        try {
            List<TopicInfo> topics = clusterManager.listTopics(clusterName, includeInternal);
            response.put("success", true);
            response.put("data", topics);
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }
    
    /**
     * Topic 管理页聚合数据：Topic 列表 + 每个 Topic 的订阅组数 / 总积压 / 订阅明细 + 集群汇总。
     * 注意：该字面量路径优先于 /topics/{topicName} 匹配，因此名为 overview 的 Topic 详情请走列表数据。
     */
    @GetMapping("/{clusterName}/topics/overview")
    public Map<String, Object> getTopicsOverview(@PathVariable String clusterName) {
        Map<String, Object> response = new HashMap<>();
        try {
            response.put("success", true);
            response.put("data", clusterManager.getTopicsOverview(clusterName));
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /**
     * 获取Topic详情
     */
    @GetMapping("/{clusterName}/topics/{topicName}")
    public Map<String, Object> getTopicDetail(
            @PathVariable String clusterName,
            @PathVariable String topicName) {
        Map<String, Object> response = new HashMap<>();
        try {
            TopicInfo topicDetail = clusterManager.getTopicDetail(clusterName, topicName);
            response.put("success", true);
            response.put("data", topicDetail);
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }
    
    /**
     * Topic 配置明细（含来源 / 是否默认值 / 只读 / 敏感），供配置编辑弹窗使用
     */
    @GetMapping("/{clusterName}/topics/{topicName}/configs")
    public Map<String, Object> getTopicConfigs(
            @PathVariable String clusterName,
            @PathVariable String topicName) {
        Map<String, Object> response = new HashMap<>();
        try {
            response.put("success", true);
            response.put("data", clusterManager.getTopicConfigEntries(clusterName, topicName));
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /**
     * 批量修改 Topic 配置（incrementalAlterConfigs）
     * <p>body：{ "topics": ["a","b"], "configs": { "retention.ms": "86400000", "cleanup.policy": "" } }
     * <p>configs 中值为空字符串表示恢复 Broker 默认值（DELETE），否则按 SET 应用。
     */
    @RequirePermission(PermCodes.TOPIC_ALTER)
    @Audit(action = "TOPIC_CONFIG_UPDATE", resourceType = "TOPIC")
    @PutMapping("/{clusterName}/topics/configs")
    public Map<String, Object> updateTopicsConfig(
            @PathVariable String clusterName,
            @RequestBody Map<String, Object> body) {
        Map<String, Object> response = new HashMap<>();
        try {
            @SuppressWarnings("unchecked")
            List<String> topics = (List<String>) body.get("topics");
            @SuppressWarnings("unchecked")
            Map<String, String> configs = (Map<String, String>) body.get("configs");

            int count = clusterManager.updateTopicsConfig(clusterName, topics, configs);
            response.put("success", true);
            response.put("data", count);
            response.put("message", "已更新 " + count + " 个 Topic 的配置");
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /**
     * 创建Topic
     */
    @RequirePermission(PermCodes.TOPIC_CREATE)
    @Audit(action = "TOPIC_CREATE", resourceType = "TOPIC")
    @PostMapping("/{clusterName}/topics")
    public Map<String, Object> createTopic(
            @PathVariable String clusterName,
            @RequestBody Map<String, Object> request) {
        Map<String, Object> response = new HashMap<>();
        try {
            String topicName = (String) request.get("name");
            int partitions = (Integer) request.getOrDefault("partitions", 1);
            short replicationFactor = ((Number) request.getOrDefault("replicationFactor", 1)).shortValue();
            
            @SuppressWarnings("unchecked")
            Map<String, String> configs = (Map<String, String>) request.get("configs");
            
            clusterManager.createTopic(clusterName, topicName, partitions, replicationFactor, configs);
            response.put("success", true);
            response.put("message", "Topic created successfully");
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }
    
    /**
     * 批量创建Topic
     */
    @RequirePermission(PermCodes.TOPIC_CREATE)
    @Audit(action = "TOPIC_CREATE_BATCH", resourceType = "TOPIC")
    @PostMapping("/{clusterName}/topics/batch")
    public Map<String, Object> createTopicsBatch(
            @PathVariable String clusterName,
            @RequestBody List<Map<String, Object>> topics) {
        Map<String, Object> response = new HashMap<>();
        try {
            clusterManager.createTopicsBatch(clusterName, topics);
            response.put("success", true);
            response.put("message", "Topics created successfully");
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }
    
    /**
     * 删除Topic
     */
    @RequirePermission(PermCodes.TOPIC_DELETE)
    @Audit(action = "TOPIC_DELETE", resourceType = "TOPIC")
    @DeleteMapping("/{clusterName}/topics/{topicName}")
    public Map<String, Object> deleteTopic(
            @PathVariable String clusterName,
            @PathVariable String topicName) {
        Map<String, Object> response = new HashMap<>();
        try {
            clusterManager.deleteTopic(clusterName, topicName);
            response.put("success", true);
            response.put("message", "Topic deleted successfully");
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }
    
    /**
     * 增加分区
     */
    @RequirePermission(PermCodes.TOPIC_ALTER)
    @Audit(action = "TOPIC_PARTITION_INCREASE", resourceType = "TOPIC")
    @PostMapping("/{clusterName}/topics/{topicName}/partitions")
    public Map<String, Object> increasePartitions(
            @PathVariable String clusterName,
            @PathVariable String topicName,
            @RequestBody Map<String, Integer> request) {
        Map<String, Object> response = new HashMap<>();
        try {
            int newPartitionCount = request.get("partitionCount");
            clusterManager.increasePartitions(clusterName, topicName, newPartitionCount);
            response.put("success", true);
            response.put("message", "Partitions increased successfully");
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /**
     * 批量删除 Topic。
     * <p>body：{ "topics": ["a","b"] }。逐个执行并返回明细，部分失败不影响其它 Topic。
     * 内部 Topic（{@code __} 开头）一律跳过。
     */
    @RequirePermission(PermCodes.TOPIC_DELETE)
    @Audit(action = "TOPIC_DELETE_BATCH", resourceType = "TOPIC")
    @PostMapping("/{clusterName}/topics/batch-delete")
    public Map<String, Object> deleteTopicsBatch(@PathVariable String clusterName,
                                                 @RequestBody(required = false) Map<String, Object> body) {
        List<String> topics = toStringList(body == null ? null : body.get("topics"));
        if (topics.isEmpty()) {
            Map<String, Object> response = new HashMap<>();
            response.put("success", false);
            response.put("error", "请至少选择一个 Topic");
            return response;
        }

        List<Map<String, Object>> results = new ArrayList<>();
        int successCount = 0;
        int failCount = 0;
        for (String topic : topics) {
            Map<String, Object> item = new HashMap<>();
            item.put("topic", topic);
            if (topic.startsWith("__")) {
                item.put("success", false);
                item.put("message", "内部 Topic 不允许删除");
                failCount++;
                results.add(item);
                continue;
            }
            try {
                clusterManager.deleteTopic(clusterName, topic);
                item.put("success", true);
                item.put("message", "已删除");
                successCount++;
            } catch (Exception e) {
                item.put("success", false);
                item.put("message", e.getMessage() == null ? "删除失败" : e.getMessage());
                failCount++;
            }
            results.add(item);
        }

        Map<String, Object> data = new HashMap<>();
        data.put("results", results);
        data.put("successCount", successCount);
        data.put("failCount", failCount);
        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("data", data);
        response.put("message", "批量删除完成：成功 " + successCount + " 个，失败 " + failCount + " 个");
        return response;
    }

    /**
     * 批量扩分区。
     * <p>body：{ "topics": ["a","b"], "mode": "INCREASE" | "SET", "increaseBy": 2, "targetCount": 12 }
     * <ul>
     *   <li>INCREASE（默认）：每个 Topic 在现有分区数基础上增加 {@code increaseBy} 个；</li>
     *   <li>SET：统一扩到 {@code targetCount} 个，已达标的 Topic 跳过（Kafka 不支持减少分区）。</li>
     * </ul>
     * 逐个执行并返回明细。
     */
    @RequirePermission(PermCodes.TOPIC_ALTER)
    @Audit(action = "TOPIC_PARTITION_INCREASE_BATCH", resourceType = "TOPIC")
    @PostMapping("/{clusterName}/topics/partitions/batch")
    public Map<String, Object> increasePartitionsBatch(@PathVariable String clusterName,
                                                       @RequestBody(required = false) Map<String, Object> body) {
        List<String> topics = toStringList(body == null ? null : body.get("topics"));
        if (topics.isEmpty()) {
            Map<String, Object> response = new HashMap<>();
            response.put("success", false);
            response.put("error", "请至少选择一个 Topic");
            return response;
        }
        String mode = body.get("mode") == null ? "INCREASE" : String.valueOf(body.get("mode")).trim().toUpperCase();
        if (!"SET".equals(mode)) mode = "INCREASE";
        int increaseBy = toInt(body.get("increaseBy"), 1);
        int targetCount = toInt(body.get("targetCount"), 0);
        if ("INCREASE".equals(mode) && increaseBy <= 0) {
            Map<String, Object> response = new HashMap<>();
            response.put("success", false);
            response.put("error", "增加的分区数需大于 0");
            return response;
        }
        if ("SET".equals(mode) && targetCount <= 0) {
            Map<String, Object> response = new HashMap<>();
            response.put("success", false);
            response.put("error", "目标分区数需大于 0");
            return response;
        }

        // 一次性拉取当前分区数（避免逐个 describeTopics）
        Map<String, Integer> currentPartitions = new HashMap<>();
        try {
            for (TopicInfo info : clusterManager.listTopics(clusterName, false)) {
                int count = info.getPartitions() == null ? 0 : info.getPartitions().size();
                currentPartitions.put(info.getName(), count);
            }
        } catch (Exception e) {
            Map<String, Object> response = new HashMap<>();
            response.put("success", false);
            response.put("error", "获取 Topic 分区信息失败: " + e.getMessage());
            return response;
        }

        List<Map<String, Object>> results = new ArrayList<>();
        int successCount = 0;
        int failCount = 0;
        int skippedCount = 0;
        for (String topic : topics) {
            Map<String, Object> item = new HashMap<>();
            item.put("topic", topic);
            if (topic.startsWith("__")) {
                item.put("success", false);
                item.put("skipped", true);
                item.put("message", "内部 Topic 不支持扩分区");
                skippedCount++;
                results.add(item);
                continue;
            }
            Integer current = currentPartitions.get(topic);
            if (current == null) {
                item.put("success", false);
                item.put("message", "Topic 不存在");
                failCount++;
                results.add(item);
                continue;
            }
            int newCount = "SET".equals(mode) ? targetCount : current + increaseBy;
            item.put("fromPartitions", current);
            if (newCount <= current) {
                item.put("success", false);
                item.put("skipped", true);
                item.put("toPartitions", current);
                item.put("message", "当前已有 " + current + " 个分区，不满足扩分区条件");
                skippedCount++;
                results.add(item);
                continue;
            }
            try {
                clusterManager.increasePartitions(clusterName, topic, newCount);
                item.put("success", true);
                item.put("toPartitions", newCount);
                item.put("message", current + " → " + newCount);
                successCount++;
            } catch (Exception e) {
                item.put("success", false);
                item.put("toPartitions", newCount);
                item.put("message", e.getMessage() == null ? "扩分区失败" : e.getMessage());
                failCount++;
            }
            results.add(item);
        }

        Map<String, Object> data = new HashMap<>();
        data.put("results", results);
        data.put("successCount", successCount);
        data.put("failCount", failCount);
        data.put("skippedCount", skippedCount);
        Map<String, Object> response = new HashMap<>();
        response.put("success", true);
        response.put("data", data);
        response.put("message", "批量扩分区完成：成功 " + successCount + " 个，失败 " + failCount + " 个，跳过 " + skippedCount + " 个");
        return response;
    }

    private static List<String> toStringList(Object value) {
        List<String> out = new ArrayList<>();
        if (value instanceof List<?> list) {
            for (Object o : list) {
                if (o == null) continue;
                String s = String.valueOf(o).trim();
                if (!s.isEmpty() && !out.contains(s)) out.add(s);
            }
        }
        return out;
    }

    private static int toInt(Object value, int defaultValue) {
        if (value == null) return defaultValue;
        try {
            return (int) Double.parseDouble(String.valueOf(value).trim());
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }
    
    // ==================== 消费者组管理 ====================
    
    /**
     * 获取所有消费者组
     */
    @GetMapping("/{clusterName}/consumer-groups")
    public Map<String, Object> listConsumerGroups(@PathVariable String clusterName) {
        Map<String, Object> response = new HashMap<>();
        try {
            // 一次批量查询填充成员数，前端无需逐组请求详情（避免 N+1）
            List<ConsumerGroupInfo> groups = clusterManager.listConsumerGroupsWithMemberCount(clusterName);
            response.put("success", true);
            response.put("data", groups);
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }
    
    /**
     * 获取消费者组详情
     */
    @GetMapping("/{clusterName}/consumer-groups/{groupId}")
    public Map<String, Object> getConsumerGroupDetail(
            @PathVariable String clusterName,
            @PathVariable String groupId) {
        Map<String, Object> response = new HashMap<>();
        try {
            ConsumerGroupInfo groupDetail = clusterManager.getConsumerGroupDetail(clusterName, groupId);
            response.put("success", true);
            response.put("data", groupDetail);
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /**
     * 获取消费者组统计信息（消息总量、已提交量、积压量、Topic/分区/成员数）
     */
    @GetMapping("/{clusterName}/consumer-groups/{groupId}/stats")
    public Map<String, Object> getConsumerGroupStats(
            @PathVariable String clusterName,
            @PathVariable String groupId) {
        Map<String, Object> response = new HashMap<>();
        try {
            Map<String, Object> stats = clusterManager.getConsumerGroupStats(clusterName, groupId);
            response.put("success", true);
            response.put("data", stats);
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }
    
    // ==================== 消息消费 ====================
    
    /**
     * 消费消息
     */
    @RequirePermission(PermCodes.MESSAGE_VIEW)
    @PostMapping("/{clusterName}/consume")
    public Map<String, Object> consumeMessages(
            @PathVariable String clusterName,
            @RequestBody Map<String, Object> request) {
        Map<String, Object> response = new HashMap<>();
        try {
            String topic = (String) request.get("topic");
            String groupId = (String) request.getOrDefault("groupId", "temp-consumer-" + System.currentTimeMillis());
            int maxMessages = (Integer) request.getOrDefault("maxMessages", 100);
            long timeoutMs = ((Number) request.getOrDefault("timeoutMs", 5000)).longValue();
            
            List<MessageInfo> messages = messageService.consumeMessages(
                    clusterName, topic, groupId, maxMessages, timeoutMs);
            
            response.put("success", true);
            response.put("data", messages);
            response.put("count", messages.size());
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }
    
    /**
     * 从指定offset消费
     */
    @RequirePermission(PermCodes.MESSAGE_VIEW)
    @PostMapping("/{clusterName}/consume/from-offset")
    public Map<String, Object> consumeFromOffset(
            @PathVariable String clusterName,
            @RequestBody Map<String, Object> request) {
        Map<String, Object> response = new HashMap<>();
        try {
            String topic = (String) request.get("topic");
            int partition = (Integer) request.get("partition");
            long offset = ((Number) request.get("offset")).longValue();
            int maxMessages = (Integer) request.getOrDefault("maxMessages", 100);
            long timeoutMs = ((Number) request.getOrDefault("timeoutMs", 5000)).longValue();
            
            List<MessageInfo> messages = messageService.consumeFromOffset(
                    clusterName, topic, partition, offset, maxMessages, timeoutMs);
            
            response.put("success", true);
            response.put("data", messages);
            response.put("count", messages.size());
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }
    
    // ==================== 消息生产 ====================
    
    /**
     * 发送单条消息
     */
    @RequirePermission(PermCodes.MESSAGE_PRODUCE)
    @PostMapping("/{clusterName}/produce")
    public Map<String, Object> produceMessage(
            @PathVariable String clusterName,
            @RequestBody MessageInfo.ProduceRequest request) {
        Map<String, Object> response = new HashMap<>();
        try {
            RecordMetadata metadata = messageService.produceMessage(clusterName, request);
            response.put("success", true);
            response.put("data", Map.of(
                    "topic", metadata.topic(),
                    "partition", metadata.partition(),
                    "offset", metadata.offset()
            ));
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }
    
    /**
     * 批量发送消息
     */
    @RequirePermission(PermCodes.MESSAGE_PRODUCE)
    @PostMapping("/{clusterName}/produce/batch")
    public Map<String, Object> produceMessagesBatch(
            @PathVariable String clusterName,
            @RequestBody List<MessageInfo.ProduceRequest> requests) {
        Map<String, Object> response = new HashMap<>();
        try {
            List<RecordMetadata> results = messageService.produceMessagesBatch(clusterName, requests);
            response.put("success", true);
            response.put("data", results.stream().map(m -> Map.of(
                    "topic", m.topic(),
                    "partition", m.partition(),
                    "offset", m.offset()
            )).toList());
            response.put("count", results.size());
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }
    
    // ==================== 监控图表 ====================

    /**
     * 获取 Topic ↔ 消费者组 拓扑数据（拓扑图用）
     * 含每个消费者组消费的分区、总偏移量、已消费偏移量、未消费偏移量（Lag）
     */
    @GetMapping("/{clusterName}/topology")
    public Map<String, Object> getTopology(@PathVariable String clusterName) {
        Map<String, Object> response = new HashMap<>();
        try {
            Map<String, Object> data = clusterManager.getTopology(clusterName);
            response.put("success", true);
            response.put("data", data);
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    // ==================== Topic 生产者监控 ====================

    /**
     * Topic 生产者监控概览（各 Topic 消息总量与生产速率）
     * @param minutes 速率统计窗口（分钟，默认 60，最大 1440）
     */
    @GetMapping("/{clusterName}/producers")
    public Map<String, Object> getProducerOverview(
            @PathVariable String clusterName,
            @RequestParam(defaultValue = "60") int minutes) {
        Map<String, Object> response = new HashMap<>();
        try {
            Map<String, Object> data = clusterManager.getProducerOverview(clusterName, minutes);
            response.put("success", true);
            response.put("data", data);
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /**
     * 指定 Topic 的活跃生产者（幂等 / 事务生产者才会持有 producerId）
     */
    @GetMapping("/{clusterName}/producers/{topic}")
    public Map<String, Object> getTopicProducers(
            @PathVariable String clusterName,
            @PathVariable String topic) {
        Map<String, Object> response = new HashMap<>();
        try {
            Map<String, Object> data = clusterManager.getTopicProducers(clusterName, topic);
            response.put("success", true);
            response.put("data", data);
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /**
     * 获取集群监控概览（节点状态分布、Topic/消费者组统计）
     */
    @GetMapping("/{clusterName}/monitor/overview")
    public Map<String, Object> getMonitorOverview(@PathVariable String clusterName) {
        Map<String, Object> response = new HashMap<>();
        try {
            Map<String, Object> data = clusterManager.getMonitorOverview(clusterName);
            response.put("success", true);
            response.put("data", data);
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /**
     * 获取消费者组 Lag 数据（供图表用）
     */
    @GetMapping("/{clusterName}/monitor/consumer-lag")
    public Map<String, Object> getConsumerLagData(@PathVariable String clusterName) {
        Map<String, Object> response = new HashMap<>();
        try {
            List<Map<String, Object>> data = clusterManager.getConsumerLagForChart(clusterName);
            response.put("success", true);
            response.put("data", data);
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /**
     * 获取时间序列指标（折线图数据）
     * @param type 指标类型: broker_active / consumer_lag / disk_usage / rebalance_count
     * @param hours 查询最近 N 小时（默认 1）
     */
    @GetMapping("/{clusterName}/monitor/timeseries")
    public Map<String, Object> getTimeSeriesMetrics(
            @PathVariable String clusterName,
            @RequestParam String type,
            @RequestParam(defaultValue = "1") int hours) {
        Map<String, Object> response = new HashMap<>();
        try {
            Map<String, Object> data = clusterManager.getTimeSeriesMetrics(clusterName, type, hours);
            response.put("success", true);
            response.put("data", data);
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /**
     * 获取多个指标类型的时序数据（共用同一条时间轴，保证多个图表 x 轴一致）
     * @param types 逗号分隔的指标类型，如 topic_msg_rate,group_msg_rate
     * @param hours 查询最近 N 小时（默认 1，最大 24）
     */
    @GetMapping("/{clusterName}/monitor/timeseries/multi")
    public Map<String, Object> getMultiTimeSeriesMetrics(
            @PathVariable String clusterName,
            @RequestParam String types,
            @RequestParam(defaultValue = "1") int hours) {
        Map<String, Object> response = new HashMap<>();
        try {
            List<String> typeList = new ArrayList<>();
            for (String t : types.split(",")) {
                if (!t.trim().isEmpty()) {
                    typeList.add(t.trim());
                }
            }
            Map<String, Object> data = clusterManager.getMultiTimeSeriesMetrics(clusterName, typeList, hours);
            response.put("success", true);
            response.put("data", data);
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /**
     * 获取集群性能指标（实时）
     * 包含消息吞吐速率、读写速率、请求延迟、连接数等
     */
    @GetMapping("/{clusterName}/monitor/performance")
    public Map<String, Object> getPerformanceMetrics(@PathVariable String clusterName) {
        Map<String, Object> response = new HashMap<>();
        try {
            Map<String, Object> data = clusterManager.getPerformanceMetrics(clusterName);
            if (data.containsKey("success") && !(Boolean) data.get("success")) {
                return data;
            }
            response.put("success", true);
            response.put("data", data.get("data"));
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /**
     * 集群分区级健康指标（副本/ISR/离线分区/控制器/Leader分布）
     */
    @GetMapping("/{clusterName}/health/cluster")
    public Map<String, Object> getClusterHealth(@PathVariable String clusterName) {
        Map<String, Object> response = new HashMap<>();
        try {
            Map<String, Object> data = clusterManager.getClusterHealth(clusterName);
            response.put("success", true);
            response.put("data", data);
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /**
     * 存在副本不足 / 离线分区的 Topic 明细
     */
    @GetMapping("/{clusterName}/health/partitions")
    public Map<String, Object> getPartitionIssues(@PathVariable String clusterName) {
        Map<String, Object> response = new HashMap<>();
        try {
            List<Map<String, Object>> data = clusterManager.getPartitionIssues(clusterName);
            response.put("success", true);
            response.put("data", data);
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /**
     * 消费者组重平衡概览（状态、成员数、分配分区数、总 Lag）
     */
    @GetMapping("/{clusterName}/consumer-groups/rebalance")
    public Map<String, Object> getRebalanceSummary(@PathVariable String clusterName) {
        Map<String, Object> response = new HashMap<>();
        try {
            List<Map<String, Object>> data = clusterManager.getConsumerGroupRebalanceSummary(clusterName);
            response.put("success", true);
            response.put("data", data);
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    // ==================== 运维操作（位点重置 / 截断消息 / 消费组删除 / 副本与 Leader） ====================

    /**
     * 重置消费者组消费位点
     * <p>请求体：{ mode: EARLIEST|LATEST|OFFSET|TIMESTAMP, offset: 100, timestamp: 1726500000000, topics: ["t1"] }
     * @param preview true 时只返回预览（目标位点与重置前后 Lag），不提交
     */
    @RequirePermission(PermCodes.CONSUMER_GROUP_MANAGE)
    @Audit(action = "OFFSET_RESET", resourceType = "CONSUMER_GROUP")
    @PostMapping("/{clusterName}/consumer-groups/{groupId}/offsets/reset")
    public Map<String, Object> resetConsumerGroupOffsets(
            @PathVariable String clusterName,
            @PathVariable String groupId,
            @RequestParam(defaultValue = "false") boolean preview,
            @RequestBody(required = false) Map<String, Object> request) {
        Map<String, Object> response = new HashMap<>();
        try {
            Map<String, Object> data = clusterManager.resetConsumerGroupOffsets(
                    clusterName, groupId, request != null ? request : new HashMap<>(), preview);
            response.put("success", true);
            response.put("data", data);
            response.put("message", preview
                    ? "预览完成，共 " + data.get("rowCount") + " 个分区"
                    : "已重置 " + data.get("rowCount") + " 个分区的位点");
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /**
     * 删除消费者组（仅允许删除无活跃成员的组）
     */
    @RequirePermission(PermCodes.CONSUMER_GROUP_MANAGE)
    @Audit(action = "CONSUMER_GROUP_DELETE", resourceType = "CONSUMER_GROUP")
    @DeleteMapping("/{clusterName}/consumer-groups/{groupId}")
    public Map<String, Object> deleteConsumerGroup(
            @PathVariable String clusterName,
            @PathVariable String groupId) {
        Map<String, Object> response = new HashMap<>();
        try {
            clusterManager.deleteConsumerGroup(clusterName, groupId);
            response.put("success", true);
            response.put("message", "消费者组已删除");
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /**
     * 按位点截断 Topic 消息（推进 low watermark）
     * <p>请求体支持三种方式：keepLastN（每分区保留最近 N 条）、
     * { mode: TIMESTAMP, timestamp: ... }、{ mode: OFFSET, partitions: [{"partition":0,"offset":100}] }
     * @param preview true 时只返回预览（将删除条数），不执行
     */
    @RequirePermission(PermCodes.TOPIC_ALTER)
    @Audit(action = "TOPIC_DELETE_RECORDS", resourceType = "TOPIC")
    @PostMapping("/{clusterName}/topics/{topicName}/delete-records")
    public Map<String, Object> truncateTopicRecords(
            @PathVariable String clusterName,
            @PathVariable String topicName,
            @RequestParam(defaultValue = "false") boolean preview,
            @RequestBody(required = false) Map<String, Object> request) {
        Map<String, Object> response = new HashMap<>();
        try {
            Map<String, Object> data = clusterManager.truncateTopicRecords(
                    clusterName, topicName, request != null ? request : new HashMap<>(), preview);
            response.put("success", true);
            response.put("data", data);
            response.put("message", preview
                    ? "预览完成，将删除约 " + data.get("totalWillDelete") + " 条消息"
                    : "已截断消息，删除约 " + data.get("totalWillDelete") + " 条");
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /**
     * 分区副本重分配
     * <p>请求体：{ mode: BALANCE, topics: ["t1"] } 或
     * { mode: MANUAL, assignments: { "t1": [ {"partition":0,"replicas":[1,2]} ] } }
     * @param preview true 时只返回重分配方案，不执行
     */
    @RequirePermission(PermCodes.PARTITION_MANAGE)
    @Audit(action = "PARTITION_REASSIGN", resourceType = "PARTITION")
    @PostMapping("/{clusterName}/partitions/reassign")
    public Map<String, Object> reassignPartitions(
            @PathVariable String clusterName,
            @RequestParam(defaultValue = "false") boolean preview,
            @RequestBody(required = false) Map<String, Object> request) {
        Map<String, Object> response = new HashMap<>();
        try {
            Map<String, Object> data = clusterManager.reassignPartitions(
                    clusterName, request != null ? request : new HashMap<>(), preview);
            response.put("success", true);
            response.put("data", data);
            response.put("message", preview
                    ? "方案生成完成，需调整 " + data.get("changedCount") + " 个分区"
                    : "已提交重分配任务，涉及 " + data.get("changedCount") + " 个分区");
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /**
     * 进行中的副本重分配任务（异步进度）
     */
    @GetMapping("/{clusterName}/partitions/reassignments")
    public Map<String, Object> listPartitionReassignments(@PathVariable String clusterName) {
        Map<String, Object> response = new HashMap<>();
        try {
            response.put("success", true);
            response.put("data", clusterManager.listPartitionReassignments(clusterName));
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }

    /**
     * Leader 选举
     * <p>请求体：{ electionType: PREFERRED|UNCLEAN, partitions: [{"topic":"t1","partition":0}] }
     * （PREFERRED 且不传 partitions 时作用于全集群；UNCLEAN 必须指定分区）
     */
    @RequirePermission(PermCodes.PARTITION_MANAGE)
    @Audit(action = "LEADER_ELECTION", resourceType = "PARTITION")
    @PostMapping("/{clusterName}/partitions/elect-leaders")
    public Map<String, Object> electLeaders(
            @PathVariable String clusterName,
            @RequestBody(required = false) Map<String, Object> request) {
        Map<String, Object> response = new HashMap<>();
        try {
            Map<String, Object> data = clusterManager.electLeaders(
                    clusterName, request != null ? request : new HashMap<>());
            response.put("success", true);
            response.put("data", data);
            response.put("message", "已发起 " + data.get("electionType")
                    + " 选举（" + data.get("scope") + "）");
        } catch (Exception e) {
            response.put("success", false);
            response.put("error", e.getMessage());
        }
        return response;
    }
}
