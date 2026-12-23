package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.dto.TopicInfo;
import cn.com.cintel.kafkamonitor.entity.ConsumerStatTopic;
import cn.com.cintel.kafkamonitor.entity.TopicRecord;
import cn.com.cintel.kafkamonitor.repository.ConsumerStatTopicRepository;
import cn.com.cintel.kafkamonitor.repository.TopicRecordRepository;
import cn.com.cintel.kafkamonitor.service.KafkaAdminService;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeConfigsOptions;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class TopicModuleTest {

    private static final String CLUSTER = "c";

    private KafkaAdminService adminService;
    private Admin admin;
    private TopicRecordRepository topicRecordRepository;
    private ConsumerStatTopicRepository statTopicRepository;
    private TopicModule module;

    @BeforeEach
    void setUp() {
        adminService = mock(KafkaAdminService.class);
        admin = mock(Admin.class);
        when(adminService.getAdminClient(CLUSTER)).thenReturn(admin);
        topicRecordRepository = mock(TopicRecordRepository.class);
        statTopicRepository = mock(ConsumerStatTopicRepository.class);
        module = new TopicModule(adminService, new DefaultAdminCall(), topicRecordRepository,
                statTopicRepository, mock(ConsumerGroupModule.class), new TopologyAssembler(),
                mock(PartitionSnapshotReader.class));
    }

    // ---------- 成功路径：持久化 ----------

    @Test
    @SuppressWarnings("deprecation")
    void listTopicsSuccessPersistsTopicRecord() {
        stubListTopics(Set.of("t"));
        Node node = new Node(0, "host", 9092);
        TopicPartitionInfo partition = new TopicPartitionInfo(0, node, List.of(node), List.of(node));
        TopicDescription td = new TopicDescription("t", false, List.of(partition));
        DescribeTopicsResult describeResult = mock(DescribeTopicsResult.class);
        when(describeResult.topicNameValues()).thenReturn(Map.of("t", KafkaFuture.completedFuture(td)));
        when(admin.describeTopics(anyCollection(), any())).thenReturn(describeResult);
        when(topicRecordRepository.findByClusterNameAndTopicName(CLUSTER, "t")).thenReturn(Optional.empty());
        when(topicRecordRepository.findByClusterName(CLUSTER)).thenReturn(List.of());

        List<TopicInfo> topics = module.listTopics(CLUSTER, false);

        assertEquals(1, topics.size());
        assertEquals("t", topics.get(0).getName());
        assertEquals(1, topics.get(0).getPartitions().size());
        verify(topicRecordRepository, times(1)).save(any(TopicRecord.class));
    }

    // ---------- 失败降级：DB 回退 ----------

    @Test
    void listTopicsFailureFallsBackToDb() {
        when(admin.listTopics(any(ListTopicsOptions.class)))
                .thenThrow(new RuntimeException("broker down"));
        TopicRecord record = TopicRecord.builder().clusterName(CLUSTER).topicName("db-topic").build();
        when(topicRecordRepository.findByClusterName(CLUSTER)).thenReturn(List.of(record));

        List<TopicInfo> topics = module.listTopics(CLUSTER, false);

        assertEquals(1, topics.size());
        assertEquals("db-topic", topics.get(0).getName());
        verify(topicRecordRepository, never()).save(any());
    }

    // ---------- 详情：批量快照替代逐分区 2N 往返 ----------

    @Test
    void getTopicDetailUsesBatchSnapshotInsteadOfPerPartitionRoundtrips() {
        Node n1 = new Node(1, "h1", 9092);
        Node n2 = new Node(2, "h2", 9092);
        TopicPartitionInfo p0 = new TopicPartitionInfo(0, n1, List.of(n1, n2), List.of(n1));
        TopicPartitionInfo p1 = new TopicPartitionInfo(1, n2, List.of(n2, n1), List.of(n2, n1));
        TopicDescription desc = new TopicDescription("t", true, List.of(p0, p1));
        DescribeTopicsResult describeResult = mock(DescribeTopicsResult.class);
        when(describeResult.allTopicNames()).thenReturn(KafkaFuture.completedFuture(Map.of("t", desc)));
        when(admin.describeTopics(anyCollection())).thenReturn(describeResult);

        TopicPartition tp0 = new TopicPartition("t", 0);
        TopicPartition tp1 = new TopicPartition("t", 1);
        Map<TopicPartition, KafkaFuture<ListOffsetsResult.ListOffsetsResultInfo>> earliest = Map.of(
                tp0, KafkaFuture.completedFuture(
                        new ListOffsetsResult.ListOffsetsResultInfo(10L, -1L, Optional.empty())),
                tp1, KafkaFuture.completedFuture(
                        new ListOffsetsResult.ListOffsetsResultInfo(20L, -1L, Optional.empty())));
        Map<TopicPartition, KafkaFuture<ListOffsetsResult.ListOffsetsResultInfo>> latest = Map.of(
                tp0, KafkaFuture.completedFuture(
                        new ListOffsetsResult.ListOffsetsResultInfo(100L, -1L, Optional.empty())),
                tp1, KafkaFuture.completedFuture(
                        new ListOffsetsResult.ListOffsetsResultInfo(80L, -1L, Optional.empty())));
        when(admin.listOffsets(anyMap())).thenReturn(
                new ListOffsetsResult(earliest), new ListOffsetsResult(latest));

        DescribeConfigsResult configsResult = mock(DescribeConfigsResult.class);
        when(configsResult.all()).thenReturn(KafkaFuture.completedFuture(Map.of()));
        when(admin.describeConfigs(anyCollection(), any(DescribeConfigsOptions.class)))
                .thenReturn(configsResult);

        TopicModule detailModule = new TopicModule(adminService, new DefaultAdminCall(),
                topicRecordRepository, statTopicRepository, mock(ConsumerGroupModule.class),
                new TopologyAssembler(), new PartitionSnapshotReader(adminService));

        TopicInfo detail = detailModule.getTopicDetail(CLUSTER, "t");

        assertEquals("t", detail.getName());
        assertTrue(detail.isInternal());
        assertEquals(2, detail.getPartitions().size());
        assertEquals(10L, detail.getPartitions().get(0).getEarliestOffset());
        assertEquals(100L, detail.getPartitions().get(0).getLatestOffset());
        assertEquals(80L, detail.getPartitions().get(1).getLatestOffset());
        assertEquals(List.of(1, 2), detail.getPartitions().get(0).getReplicas());
        verify(admin, times(1)).describeTopics(anyCollection());
        verify(admin, times(2)).listOffsets(anyMap());
    }

    // ---------- 详情失败：不存在返回空对象并清理残留 ----------

    @Test
    void getTopicDetailMissingReturnsEmptyObjectAndCleansResidue() {
        DescribeTopicsResult describeResult = mock(DescribeTopicsResult.class);
        KafkaFutureImpl<Map<String, TopicDescription>> failed = new KafkaFutureImpl<>();
        failed.completeExceptionally(new UnknownTopicOrPartitionException("gone"));
        when(describeResult.allTopicNames()).thenReturn(failed);
        when(admin.describeTopics(anyCollection())).thenReturn(describeResult);

        TopicRecord topicRecord = TopicRecord.builder().clusterName(CLUSTER).topicName("gone").build();
        ConsumerStatTopic statRecord = mock(ConsumerStatTopic.class);
        when(topicRecordRepository.findByClusterNameAndTopicName(CLUSTER, "gone"))
                .thenReturn(Optional.of(topicRecord));
        when(statTopicRepository.findByClusterNameAndTopicName(CLUSTER, "gone"))
                .thenReturn(Optional.of(statRecord));

        TopicModule detailModule = new TopicModule(adminService, new DefaultAdminCall(),
                topicRecordRepository, statTopicRepository, mock(ConsumerGroupModule.class),
                new TopologyAssembler(), new PartitionSnapshotReader(adminService));
        TopicInfo detail = detailModule.getTopicDetail(CLUSTER, "gone");

        assertEquals("gone", detail.getName());
        assertNull(detail.getPartitions());
        assertNull(detail.getConfigs());
        verify(topicRecordRepository).delete(topicRecord);
        verify(statTopicRepository).delete(statRecord);
    }

    // ---------- stubs ----------

    private void stubListTopics(Set<String> names) {
        ListTopicsResult result = mock(ListTopicsResult.class);
        when(result.names()).thenReturn(KafkaFuture.completedFuture(names));
        when(admin.listTopics(any(ListTopicsOptions.class))).thenReturn(result);
    }
}
