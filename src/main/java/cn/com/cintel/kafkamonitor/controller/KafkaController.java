package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.dto.*;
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
     * 创建Topic
     */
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
    
    // ==================== 消费者组管理 ====================
    
    /**
     * 获取所有消费者组
     */
    @GetMapping("/{clusterName}/consumer-groups")
    public Map<String, Object> listConsumerGroups(@PathVariable String clusterName) {
        Map<String, Object> response = new HashMap<>();
        try {
            List<ConsumerGroupInfo> groups = clusterManager.listConsumerGroups(clusterName);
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
}
