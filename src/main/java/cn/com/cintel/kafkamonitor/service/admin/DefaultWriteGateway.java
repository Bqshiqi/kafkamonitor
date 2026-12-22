package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.service.KafkaAdminService;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.NewPartitionReassignment;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.ElectionType;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.springframework.stereotype.Service;

import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * {@link WriteGateway} 默认实现：机械地取 Admin、调用原生方法并等待 Future。
 * <p>
 * 不捕获/转换异常，也不引入统一超时；异常原样抛给 KCM 的既有处理逻辑。
 */
@Service
public class DefaultWriteGateway implements WriteGateway {

    private final KafkaAdminService adminService;

    public DefaultWriteGateway(KafkaAdminService adminService) {
        this.adminService = adminService;
    }

    @Override
    public void createTopics(String clusterName, Collection<NewTopic> topics)
            throws InterruptedException, ExecutionException {
        adminService.getAdminClient(clusterName).createTopics(topics).all().get();
    }

    @Override
    public void deleteTopics(String clusterName, Collection<String> topicNames)
            throws InterruptedException, ExecutionException {
        adminService.getAdminClient(clusterName).deleteTopics(topicNames).all().get();
    }

    @Override
    public void createPartitions(String clusterName, Map<String, NewPartitions> partitions)
            throws InterruptedException, ExecutionException {
        adminService.getAdminClient(clusterName).createPartitions(partitions).all().get();
    }

    @Override
    public void incrementalAlterConfigs(String clusterName,
                                        Map<ConfigResource, Collection<AlterConfigOp>> configs)
            throws InterruptedException, ExecutionException {
        adminService.getAdminClient(clusterName).incrementalAlterConfigs(configs).all().get();
    }

    @Override
    public void incrementalAlterConfigs(String clusterName,
                                        Map<ConfigResource, Collection<AlterConfigOp>> configs,
                                        long timeout, TimeUnit unit)
            throws InterruptedException, ExecutionException, TimeoutException {
        adminService.getAdminClient(clusterName).incrementalAlterConfigs(configs).all().get(timeout, unit);
    }

    @Override
    public void alterConsumerGroupOffsets(String clusterName, String groupId,
                                          Map<TopicPartition, OffsetAndMetadata> offsets)
            throws InterruptedException, ExecutionException {
        adminService.getAdminClient(clusterName).alterConsumerGroupOffsets(groupId, offsets).all().get();
    }

    @Override
    public void deleteConsumerGroups(String clusterName, Collection<String> groupIds)
            throws InterruptedException, ExecutionException {
        adminService.getAdminClient(clusterName).deleteConsumerGroups(groupIds).all().get();
    }

    @Override
    public void deleteRecords(String clusterName, Map<TopicPartition, RecordsToDelete> records)
            throws InterruptedException, ExecutionException {
        adminService.getAdminClient(clusterName).deleteRecords(records).all().get();
    }

    @Override
    public void alterPartitionReassignments(String clusterName,
                                            Map<TopicPartition, Optional<NewPartitionReassignment>> reassignments)
            throws InterruptedException, ExecutionException {
        adminService.getAdminClient(clusterName).alterPartitionReassignments(reassignments).all().get();
    }

    @Override
    public void electLeaders(String clusterName, ElectionType type, Set<TopicPartition> partitions)
            throws InterruptedException, ExecutionException {
        adminService.getAdminClient(clusterName).electLeaders(type, partitions).all().get();
    }
}
