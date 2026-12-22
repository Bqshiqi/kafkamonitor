package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.dto.TopicInfo;
import cn.com.cintel.kafkamonitor.repository.BrokerNodeRepository;
import cn.com.cintel.kafkamonitor.repository.ConsumerStatTopicRepository;
import cn.com.cintel.kafkamonitor.repository.MetricsSnapshotRepository;
import cn.com.cintel.kafkamonitor.repository.TopicRecordRepository;
import cn.com.cintel.kafkamonitor.service.admin.ClusterOpsModule;
import cn.com.cintel.kafkamonitor.service.admin.ConsumerGroupModule;
import cn.com.cintel.kafkamonitor.service.admin.PartitionSnapshotReader;
import cn.com.cintel.kafkamonitor.service.admin.TelemetryModule;
import cn.com.cintel.kafkamonitor.service.admin.TopicModule;
import cn.com.cintel.kafkamonitor.service.admin.TopologyAssembler;
import cn.com.cintel.kafkamonitor.service.admin.WriteGateway;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class KafkaClusterManagerWriteTest {

    private static final String CLUSTER = "c";

    private KafkaAdminService adminService;
    private TopicModule topicModule;
    private WriteGateway writeGateway;
    private KafkaClusterManager manager;

    @BeforeEach
    void setUp() {
        adminService = mock(KafkaAdminService.class);
        ConsumerGroupModule consumerGroupModule = mock(ConsumerGroupModule.class);
        TelemetryModule telemetryModule = mock(TelemetryModule.class);
        topicModule = mock(TopicModule.class);
        TopologyAssembler topologyAssembler = mock(TopologyAssembler.class);
        BrokerNodeRepository brokerNodeRepository = mock(BrokerNodeRepository.class);
        TopicRecordRepository topicRecordRepository = mock(TopicRecordRepository.class);
        ConsumerStatTopicRepository statTopicRepository = mock(ConsumerStatTopicRepository.class);
        MetricsSnapshotRepository metricsSnapshotRepository = mock(MetricsSnapshotRepository.class);
        KafkaMessageService messageService = mock(KafkaMessageService.class);
        writeGateway = mock(WriteGateway.class);
        ClusterOpsModule clusterOpsModule = new ClusterOpsModule(writeGateway, adminService, topicModule,
                consumerGroupModule, mock(PartitionSnapshotReader.class));

        manager = new KafkaClusterManager(adminService, consumerGroupModule, telemetryModule, topicModule,
                topologyAssembler, brokerNodeRepository, topicRecordRepository, statTopicRepository,
                metricsSnapshotRepository, messageService, clusterOpsModule);
    }

    @Test
    void createTopicDelegatesToGatewayAndSkipsAdmin() throws Exception {
        Map<String, String> configs = Map.of("cleanup.policy", "compact");

        manager.createTopic(CLUSTER, "t", 3, (short) 2, configs);

        ArgumentCaptor<Collection<NewTopic>> captor = ArgumentCaptor.forClass(Collection.class);
        verify(writeGateway).createTopics(eq(CLUSTER), captor.capture());
        NewTopic passed = captor.getValue().iterator().next();
        assertEquals("t", passed.name());
        assertEquals(3, passed.numPartitions());
        assertEquals((short) 2, passed.replicationFactor());
        assertEquals(configs, passed.configs());
        verifyNoInteractions(adminService);
    }

    @Test
    void deleteTopicDelegatesToGatewayAndCleansUp() throws Exception {
        manager.deleteTopic(CLUSTER, "t");

        verify(writeGateway).deleteTopics(CLUSTER, List.of("t"));
        verify(topicModule).cleanupDeletedTopic(CLUSTER, "t");
        verifyNoInteractions(adminService);
    }

    @Test
    void increasePartitionsRejectsNonIncreasingCountBeforeGateway() throws Exception {
        TopicInfo current = TopicInfo.builder()
                .partitions(List.of(new TopicInfo.PartitionInfo(), new TopicInfo.PartitionInfo()))
                .build();
        when(topicModule.getTopicDetail(CLUSTER, "t")).thenReturn(current);

        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> manager.increasePartitions(CLUSTER, "t", 2));

        assertTrue(ex.getMessage().contains("分区数只能增加"));
        verify(writeGateway, never()).createPartitions(anyString(), anyMap());
    }
}
