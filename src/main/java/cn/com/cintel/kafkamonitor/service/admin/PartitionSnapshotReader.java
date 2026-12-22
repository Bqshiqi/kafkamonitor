package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.service.KafkaAdminService;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

/**
 * 分区位点快照读取器：供 TopicModule 与运维写模块共用的 3 次 Admin 往返（describeTopics + 两次 listOffsets）。
 * <p>维持原 {@code get()} 无超时语义（严守 ADR-0011 / ADR-0002 的 Admin 等待边界）；
 * 原实现无 catch、异常向上传播，本类保持一致。
 */
@Service
public class PartitionSnapshotReader {

    /** 分区快照：副本分布 + 位点范围（7 个 typed 字段）。 */
    public record PartitionSnapshot(String topic,
                                    int partition,
                                    int leader,
                                    List<Integer> replicas,
                                    List<Integer> isr,
                                    long earliestOffset,
                                    long logEndOffset) {
    }

    private final KafkaAdminService adminService;

    public PartitionSnapshotReader(KafkaAdminService adminService) {
        this.adminService = adminService;
    }

    /**
     * 批量获取若干 Topic 各分区的副本分布与位点范围，返回已解包的快照列表。
     * topicNames 为空时直接返回空列表，不发起 Admin 请求。
     */
    public List<PartitionSnapshot> describe(String clusterName, Collection<String> topicNames)
            throws ExecutionException, InterruptedException {
        List<PartitionSnapshot> snapshots = new ArrayList<>();
        if (topicNames == null || topicNames.isEmpty()) {
            return snapshots;
        }

        Admin adminClient = adminService.getAdminClient(clusterName);
        Map<String, TopicDescription> descriptions = adminClient.describeTopics(topicNames)
                .allTopicNames().get();
        Map<TopicPartition, OffsetSpec> earliestSpecs = new LinkedHashMap<>();
        for (TopicDescription desc : descriptions.values()) {
            for (TopicPartitionInfo p : desc.partitions()) {
                List<Integer> replicas = p.replicas().stream().map(Node::id).collect(Collectors.toList());
                List<Integer> isr = p.isr().stream().map(Node::id).collect(Collectors.toList());
                int leader = p.leader() != null ? p.leader().id() : -1;
                snapshots.add(new PartitionSnapshot(
                        desc.name(), p.partition(), leader, replicas, isr, 0L, 0L));
                earliestSpecs.put(new TopicPartition(desc.name(), p.partition()), OffsetSpec.earliest());
            }
        }
        if (snapshots.isEmpty()) {
            return snapshots;
        }

        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> earliest =
                adminClient.listOffsets(earliestSpecs).all().get();
        Map<TopicPartition, OffsetSpec> latestSpecs = earliestSpecs.keySet().stream()
                .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> latest =
                adminClient.listOffsets(latestSpecs).all().get();

        List<PartitionSnapshot> resolved = new ArrayList<>(snapshots.size());
        for (PartitionSnapshot s : snapshots) {
            TopicPartition tp = new TopicPartition(s.topic(), s.partition());
            long earliestOffset = earliest.containsKey(tp) ? earliest.get(tp).offset() : 0L;
            long logEndOffset = latest.containsKey(tp) ? latest.get(tp).offset() : 0L;
            resolved.add(new PartitionSnapshot(s.topic(), s.partition(), s.leader(),
                    s.replicas(), s.isr(), earliestOffset, logEndOffset));
        }
        return resolved;
    }
}
