package cn.com.cintel.kafkamonitor.service.admin;

import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.NewPartitionReassignment;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.ElectionType;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;

import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * 写路径 gateway seam：把 11 个写操作的「取 Admin → 调用原生方法 → 等待 Future」收拢到一处。
 * <p>
 * 与读路径的 {@link AdminCall} 对称，但本接口<b>不</b>统一超时、<b>不</b>捕获或转换异常：
 * KCM 现有的校验、降级、局部 catch 与 controller 逐项结果逻辑保持在调用点不变。
 * 等待语义保持原样——10 个操作用裸 {@code .all().get()}；批量修改 Topic 配置用
 * {@code .all().get(15, TimeUnit.SECONDS)}，由带超时的重载承载。
 * <p>
 * createTopic / createTopicsBatch 共用 {@link #createTopics}；updateBrokerConfig /
 * updateTopicsConfig 共用 {@link #incrementalAlterConfigs}，调用点各自构造参数。
 */
public interface WriteGateway {

    /** 创建 Topic（单个与批量共用）。 */
    void createTopics(String clusterName, Collection<NewTopic> topics)
            throws InterruptedException, ExecutionException;

    /** 删除 Topic。 */
    void deleteTopics(String clusterName, Collection<String> topicNames)
            throws InterruptedException, ExecutionException;

    /** 增加分区。 */
    void createPartitions(String clusterName, Map<String, NewPartitions> partitions)
            throws InterruptedException, ExecutionException;

    /** 增量修改配置（Broker 配置：裸 {@code .all().get()}）。 */
    void incrementalAlterConfigs(String clusterName,
                                 Map<ConfigResource, Collection<AlterConfigOp>> configs)
            throws InterruptedException, ExecutionException;

    /** 增量修改配置（批量 Topic 配置：保留 15 秒超时，原样转发）。 */
    void incrementalAlterConfigs(String clusterName,
                                 Map<ConfigResource, Collection<AlterConfigOp>> configs,
                                 long timeout, TimeUnit unit)
            throws InterruptedException, ExecutionException, TimeoutException;

    /** 重置消费者组位点。 */
    void alterConsumerGroupOffsets(String clusterName, String groupId,
                                   Map<TopicPartition, OffsetAndMetadata> offsets)
            throws InterruptedException, ExecutionException;

    /** 删除消费者组。 */
    void deleteConsumerGroups(String clusterName, Collection<String> groupIds)
            throws InterruptedException, ExecutionException;

    /** 按位点截断消息。 */
    void deleteRecords(String clusterName, Map<TopicPartition, RecordsToDelete> records)
            throws InterruptedException, ExecutionException;

    /** 提交分区副本重分配。 */
    void alterPartitionReassignments(String clusterName,
                                     Map<TopicPartition, Optional<NewPartitionReassignment>> reassignments)
            throws InterruptedException, ExecutionException;

    /** Leader 选举；{@code partitions} 为 null 表示全集群。 */
    void electLeaders(String clusterName, ElectionType type, Set<TopicPartition> partitions)
            throws InterruptedException, ExecutionException;
}
