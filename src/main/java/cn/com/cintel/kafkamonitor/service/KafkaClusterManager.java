package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.dto.BrokerInfo;
import cn.com.cintel.kafkamonitor.dto.ConsumerGroupInfo;
import cn.com.cintel.kafkamonitor.dto.TopicInfo;
import cn.com.cintel.kafkamonitor.entity.BrokerNode;
import cn.com.cintel.kafkamonitor.repository.BrokerNodeRepository;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

@Service
public class KafkaClusterManager {

    private static final Logger log = LoggerFactory.getLogger(KafkaClusterManager.class);
    
    private final KafkaAdminService adminService;
    private final BrokerNodeRepository brokerNodeRepository;
    
    public KafkaClusterManager(KafkaAdminService adminService,
                               BrokerNodeRepository brokerNodeRepository) {
        this.adminService = adminService;
        this.brokerNodeRepository = brokerNodeRepository;
    }
    
    /**
     * 获取集群节点列表（含在线状态、控制器标识）
     * 通过 describeCluster + Topic分区副本信息 发现全部节点，包括离线节点
     */
    public List<BrokerInfo> getBrokers(String clusterName) throws ExecutionException, InterruptedException {
        AdminClient adminClient = adminService.getAdminClient(clusterName);
        DescribeClusterResult result = adminClient.describeCluster();

        // 1. 集群元数据中的节点（通常是在线 + 刚离线的）
        Collection<Node> clusterNodes = result.nodes().get();
        Node controllerNode = result.controller().get();
        int controllerId = (controllerNode != null) ? controllerNode.id() : -1;

        // 2. 从 Topic 分区副本中收集所有 Broker ID（包括离线节点的副本）
        Set<Integer> allBrokerIds = new LinkedHashSet<>();
        Map<Integer, NodeInfo> nodeDetails = new LinkedHashMap<>();

        // 先录入集群元数据节点
        for (Node node : clusterNodes) {
            allBrokerIds.add(node.id());
            nodeDetails.put(node.id(), new NodeInfo(node.host(), node.port(), node.rack()));
        }

        // 从 Topic 分区信息中收集更多 Broker ID
        // 限制拉取数量避免海量 Topic 导致超时
        try {
            List<String> allTopics = new ArrayList<>(adminClient.listTopics(
                    new ListTopicsOptions().listInternal(true))
                    .names().get(3, TimeUnit.SECONDS));
            int limit = Math.min(allTopics.size(), 20);
            if (limit > 0) {
                DescribeTopicsResult topicsResult = adminClient.describeTopics(
                        allTopics.subList(0, limit),
                        new DescribeTopicsOptions().timeoutMs(8000));
                @SuppressWarnings("deprecation")
                Map<String, KafkaFuture<TopicDescription>> futureMap = topicsResult.topicNameValues();
                for (Map.Entry<String, KafkaFuture<TopicDescription>> entry : futureMap.entrySet()) {
                    try {
                        TopicDescription td = entry.getValue().get(5, TimeUnit.SECONDS);
                        for (TopicPartitionInfo partition : td.partitions()) {
                            for (Node replica : partition.replicas()) {
                                allBrokerIds.add(replica.id());
                                nodeDetails.putIfAbsent(replica.id(),
                                        new NodeInfo(replica.host(), replica.port(), replica.rack()));
                            }
                        }
                    } catch (TimeoutException e) {
                        log.debug("Topic {} 描述超时，跳过: {}", entry.getKey(), e.getMessage());
                    }
                }
            }
        } catch (Exception e) {
            log.warn("从 Topic 分区中收集 Broker 信息时出错: {}", e.getMessage());
        }

        // 3. 构建完整节点列表（逐步探测在线状态）
        List<BrokerInfo> brokers = new ArrayList<>();
        for (Integer brokerId : allBrokerIds) {
            NodeInfo detail = nodeDetails.get(brokerId);
            boolean online = checkBrokerOnline(adminClient, brokerId);
            brokers.add(BrokerInfo.builder()
                    .id(brokerId)
                    .host(detail != null ? detail.host : "unknown")
                    .port(detail != null ? detail.port : -1)
                    .rack(detail != null ? detail.rack : null)
                    .status(online ? "online" : "offline")
                    .controller(brokerId == controllerId)
                    .build());
        }

        // 4. 持久化节点信息到 MySQL
        persistBrokerNodes(clusterName, brokers, controllerId);

        return brokers;
    }

    /**
     * 节点信息内部类（用于临时存储 host/port/rack）
     */
    private record NodeInfo(String host, int port, String rack) {}

    /**
     * 将 Broker 节点信息持久化到数据库（upsert）
     */
    private void persistBrokerNodes(String clusterName, List<BrokerInfo> brokers, int controllerId) {
        try {
            for (BrokerInfo broker : brokers) {
                BrokerNode node = brokerNodeRepository
                        .findByClusterNameAndBrokerId(clusterName, broker.getId())
                        .orElse(BrokerNode.builder()
                                .clusterName(clusterName)
                                .brokerId(broker.getId())
                                .build());
                node.setHost(broker.getHost());
                node.setPort(broker.getPort());
                node.setRack(broker.getRack());
                node.setStatus(broker.getStatus());
                node.setIsController(broker.getId() == controllerId);
                node.setLastCheckTime(java.time.LocalDateTime.now());
                brokerNodeRepository.save(node);
            }
        } catch (Exception e) {
            log.warn("持久化 Broker 节点信息时出错: {}", e.getMessage());
        }
    }
    
    /**
     * 检测指定 Broker 是否在线
     * 通过尝试获取 Broker 配置来判断连通性
     */
    private boolean checkBrokerOnline(AdminClient adminClient, int brokerId) {
        try {
            ConfigResource resource = new ConfigResource(
                    ConfigResource.Type.BROKER, String.valueOf(brokerId));
            DescribeConfigsResult configsResult = adminClient.describeConfigs(
                    Collections.singleton(resource),
                    new DescribeConfigsOptions().timeoutMs(3000));
            configsResult.all().get(3, TimeUnit.SECONDS);
            return true;
        } catch (TimeoutException e) {
            log.debug("Broker {} 连接超时，判定为离线", brokerId);
            return false;
        } catch (Exception e) {
            log.debug("Broker {} 探测失败: {}", brokerId, e.getMessage());
            return false;
        }
    }
    
    /**
     * 获取所有Topic列表
     */
    public List<TopicInfo> listTopics(String clusterName, boolean includeInternal) 
            throws ExecutionException, InterruptedException {
        AdminClient adminClient = adminService.getAdminClient(clusterName);
        ListTopicsOptions options = new ListTopicsOptions();
        options.listInternal(includeInternal);
        
        ListTopicsResult result = adminClient.listTopics(options);
        Set<String> topicNames = result.names().get();
        
        return topicNames.stream()
                .map(name -> TopicInfo.builder().name(name).build())
                .collect(Collectors.toList());
    }
    
    /**
     * 获取Topic详细信息
     */
    public TopicInfo getTopicDetail(String clusterName, String topicName) 
            throws ExecutionException, InterruptedException {
        AdminClient adminClient = adminService.getAdminClient(clusterName);
        
        // 获取分区信息
        DescribeTopicsResult describeResult = adminClient.describeTopics(Collections.singletonList(topicName));
        TopicDescription description = describeResult.topicNameValues().get(topicName).get();
        
        List<TopicInfo.PartitionInfo> partitionInfos = description.partitions().stream()
                .map(partition -> {
                    TopicPartition tp = new TopicPartition(topicName, partition.partition());
                    
                    // 获取offset信息
                    Map<TopicPartition, Long> beginningOffsets;
                    Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> endOffsets;
                    try {
                        beginningOffsets = adminClient.listOffsets(Collections.singletonMap(tp, OffsetSpec.earliest())).all().get()
                                .entrySet().stream()
                                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().offset()));
                        endOffsets = adminClient.listOffsets(Collections.singletonMap(tp, OffsetSpec.latest())).all().get();
                    } catch (Exception e) {
                        throw new RuntimeException("Failed to get offsets", e);
                    }
                    
                    return TopicInfo.PartitionInfo.builder()
                            .partition(partition.partition())
                            .leader(partition.leader() != null ? partition.leader().id() : -1)
                            .replicas(partition.replicas().stream().map(Node::id).collect(Collectors.toList()))
                            .isr(partition.isr().stream().map(Node::id).collect(Collectors.toList()))
                            .earliestOffset(beginningOffsets.getOrDefault(tp, 0L))
                            .latestOffset(endOffsets.containsKey(tp) ? endOffsets.get(tp).offset() : 0L)
                            .build();
                })
                .collect(Collectors.toList());
        
        // 获取配置信息
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topicName);
        DescribeConfigsResult configResult = adminClient.describeConfigs(Collections.singletonList(resource));
        Config config = configResult.all().get().get(resource);
        
        Map<String, String> configs = new HashMap<>();
        for (ConfigEntry entry : config.entries()) {
            configs.put(entry.name(), entry.value());
        }
        
        return TopicInfo.builder()
                .name(topicName)
                .internal(description.isInternal())
                .partitions(partitionInfos)
                .configs(configs)
                .build();
    }
    
    /**
     * 创建Topic
     */
    public void createTopic(String clusterName, String topicName, int partitions, short replicationFactor, 
                           Map<String, String> configs) throws ExecutionException, InterruptedException {
        AdminClient adminClient = adminService.getAdminClient(clusterName);
        
        NewTopic newTopic = new NewTopic(topicName, partitions, replicationFactor);
        if (configs != null && !configs.isEmpty()) {
            newTopic.configs(configs);
        }
        
        CreateTopicsResult result = adminClient.createTopics(Collections.singletonList(newTopic));
        result.all().get(); // Wait for completion
    }
    
    /**
     * 批量创建Topic
     */
    public void createTopicsBatch(String clusterName, List<Map<String, Object>> topics) 
            throws ExecutionException, InterruptedException {
        AdminClient adminClient = adminService.getAdminClient(clusterName);
        
        List<NewTopic> newTopics = topics.stream().map(topic -> {
            NewTopic newTopic = new NewTopic(
                    (String) topic.get("name"),
                    (Integer) topic.getOrDefault("partitions", 1),
                    ((Number) topic.getOrDefault("replicationFactor", 1)).shortValue()
            );
            
            @SuppressWarnings("unchecked")
            Map<String, String> configs = (Map<String, String>) topic.get("configs");
            if (configs != null && !configs.isEmpty()) {
                newTopic.configs(configs);
            }
            
            return newTopic;
        }).collect(Collectors.toList());
        
        CreateTopicsResult result = adminClient.createTopics(newTopics);
        result.all().get();
    }
    
    /**
     * 删除Topic
     */
    public void deleteTopic(String clusterName, String topicName) 
            throws ExecutionException, InterruptedException {
        AdminClient adminClient = adminService.getAdminClient(clusterName);
        DeleteTopicsResult result = adminClient.deleteTopics(Collections.singletonList(topicName));
        result.all().get();
    }
    
    /**
     * 增加分区
     */
    public void increasePartitions(String clusterName, String topicName, int newPartitionCount) 
            throws ExecutionException, InterruptedException {
        AdminClient adminClient = adminService.getAdminClient(clusterName);
        
        Map<String, NewPartitions> newPartitionsMap = new HashMap<>();
        newPartitionsMap.put(topicName, NewPartitions.increaseTo(newPartitionCount));
        
        CreatePartitionsResult result = adminClient.createPartitions(newPartitionsMap);
        result.all().get();
    }
    
    /**
     * 更新Broker配置
     */
    public void updateBrokerConfig(String clusterName, int brokerId, Map<String, String> configs) 
            throws ExecutionException, InterruptedException {
        AdminClient adminClient = adminService.getAdminClient(clusterName);
        
        ConfigResource resource = new ConfigResource(ConfigResource.Type.BROKER, String.valueOf(brokerId));
        List<AlterConfigOp> alterConfigOps = configs.entrySet().stream()
                .map(entry -> new AlterConfigOp(
                        new ConfigEntry(entry.getKey(), entry.getValue()),
                        AlterConfigOp.OpType.SET
                ))
                .collect(Collectors.toList());
        
        Map<ConfigResource, Collection<AlterConfigOp>> operations = Collections.singletonMap(resource, alterConfigOps);
        AlterConfigsResult result = adminClient.incrementalAlterConfigs(operations);
        result.all().get();
    }
    
    /**
     * 获取所有消费者组
     */
    @SuppressWarnings("deprecation")
    public List<ConsumerGroupInfo> listConsumerGroups(String clusterName)
            throws ExecutionException, InterruptedException {
        AdminClient adminClient = adminService.getAdminClient(clusterName);

        // 使用 listConsumerGroups() API（虽然标记为deprecated，但是标准用法）
        ListConsumerGroupsResult result = adminClient.listConsumerGroups();
        Collection<ConsumerGroupListing> groups = result.all().get();

        return groups.stream()
                .map(group -> ConsumerGroupInfo.builder()
                        .groupId(group.groupId())
                        .state(group.state() != null ? group.state().toString() : "UNKNOWN")
                        .build())
                .collect(Collectors.toList());
    }
    
    /**
     * 获取消费者组详情
     */
    public ConsumerGroupInfo getConsumerGroupDetail(String clusterName, String groupId) 
            throws ExecutionException, InterruptedException {
        AdminClient adminClient = adminService.getAdminClient(clusterName);
        
        // 获取组成员
        DescribeConsumerGroupsResult describeResult = adminClient.describeConsumerGroups(Collections.singletonList(groupId));
        ConsumerGroupDescription groupDesc = describeResult.describedGroups().get(groupId).get();
        
        List<ConsumerGroupInfo.MemberInfo> members = groupDesc.members().stream()
                .map(member -> ConsumerGroupInfo.MemberInfo.builder()
                        .memberId(member.consumerId())
                        .clientId(member.clientId())
                        .host(member.host())
                        .assignments(member.assignment().topicPartitions().stream()
                                .map(tp -> tp.topic() + "-" + tp.partition())
                                .collect(Collectors.toList()))
                        .build())
                .collect(Collectors.toList());
        
        // 获取offset信息
        Map<TopicPartition, OffsetAndMetadata> offsets = adminClient.listConsumerGroupOffsets(groupId)
                .partitionsToOffsetAndMetadata().get();
        
        // 获取最新的log end offset
        Set<TopicPartition> topicPartitions = offsets.keySet();
        Map<TopicPartition, OffsetSpec> offsetSpecs = topicPartitions.stream()
                .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
        
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> endOffsets = 
                adminClient.listOffsets(offsetSpecs).all().get();
        
        List<ConsumerGroupInfo.TopicOffsetInfo> offsetInfos = offsets.entrySet().stream()
                .map(entry -> {
                    TopicPartition tp = entry.getKey();
                    long currentOffset = entry.getValue().offset();
                    long logEndOffset = endOffsets.containsKey(tp) ? endOffsets.get(tp).offset() : 0;
                    
                    return ConsumerGroupInfo.TopicOffsetInfo.builder()
                            .topic(tp.topic())
                            .partition(tp.partition())
                            .currentOffset(currentOffset)
                            .logEndOffset(logEndOffset)
                            .lag(logEndOffset - currentOffset)
                            .build();
                })
                .collect(Collectors.toList());
        
        return ConsumerGroupInfo.builder()
                .groupId(groupId)
                .state(groupDesc.state().toString())
                .protocol(groupDesc.partitionAssignor() != null ? groupDesc.partitionAssignor() : "")
                .members(members)
                .offsets(offsetInfos)
                .build();
    }
}
