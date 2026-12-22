package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot;
import cn.com.cintel.kafkamonitor.dto.ConsumerGroupInfo;
import cn.com.cintel.kafkamonitor.service.KafkaAdminService;
import cn.com.cintel.kafkamonitor.service.telemetry.HealthSample;
import cn.com.cintel.kafkamonitor.service.telemetry.TelemetrySamplePort;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListPartitionReassignmentsResult;
import org.apache.kafka.clients.admin.PartitionReassignment;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class DefaultClusterReadPortTest {

    private static final String CLUSTER = "c";

    private Admin admin;
    private TelemetryModule telemetryModule;
    private TelemetrySamplePort telemetrySamplePort;
    private TopicModule topicModule;
    private ConsumerGroupModule consumerGroupModule;
    private DefaultClusterReadPort port;

    @BeforeEach
    void setUp() {
        KafkaAdminService adminService = mock(KafkaAdminService.class);
        AdminCall adminCall = mock(AdminCall.class);
        admin = mock(Admin.class);
        ListPartitionReassignmentsResult result = mock(ListPartitionReassignmentsResult.class);
        when(adminService.getAdminClient(CLUSTER)).thenReturn(admin);
        when(admin.listPartitionReassignments()).thenReturn(result);
        when(result.reassignments()).thenReturn(KafkaFuture.completedFuture(Map.of(
                new TopicPartition("biz", 0), mock(PartitionReassignment.class),
                new TopicPartition("biz", 1), mock(PartitionReassignment.class))));
        when(adminCall.await(any(), anyLong(), anyString(), anyString()))
                .thenAnswer(inv -> ((KafkaFuture<?>) inv.getArgument(0)).get());

        telemetryModule = mock(TelemetryModule.class);
        telemetrySamplePort = mock(TelemetrySamplePort.class);
        topicModule = mock(TopicModule.class);
        consumerGroupModule = mock(ConsumerGroupModule.class);
        port = new DefaultClusterReadPort(adminService, adminCall,
                telemetryModule, telemetrySamplePort, topicModule, consumerGroupModule);
    }

    @Test
    void readDecodesSixTypedFields() {
        when(telemetrySamplePort.readHealthSample(CLUSTER)).thenReturn(HealthSample.builder()
                .success(true).controllerId(1).controllerHost("h:9092").clusterId("cid")
                .totalReplicas(6).inSyncReplicas(5).underReplicatedPartitions(1)
                .offlinePartitions(0).leaderDistribution(Map.of(0, 2, 1, 1)).build());
        when(topicModule.getTopicsOverview(CLUSTER)).thenReturn(Map.of("topics", List.of(
                Map.of("name", "biz", "internal", false, "replicationFactor", 3, "partitionCount", 2),
                Map.of("name", "__consumer_offsets", "internal", true, "replicationFactor", 3))));
        when(telemetryModule.getPartitionIssues(CLUSTER)).thenReturn(List.of(
                Map.of("topic", "__consumer_offsets", "partition", 0, "leader", -1,
                        "replicas", List.of(0, 1), "isr", List.of(0), "underReplicated", true, "offline", true)));
        when(consumerGroupModule.listConsumerGroupsWithOffsets(CLUSTER)).thenReturn(List.of(
                ConsumerGroupInfo.builder()
                        .groupId("g1").state("Stable")
                        .members(List.of(ConsumerGroupInfo.MemberInfo.builder().memberId("m1").build()))
                        .offsets(List.of(ConsumerGroupInfo.TopicOffsetInfo.builder().lag(7L).build(),
                                ConsumerGroupInfo.TopicOffsetInfo.builder().lag(3L).build()))
                        .build()));
        when(topicModule.getTopicsConfigs(eq(CLUSTER), anyCollection())).thenReturn(
                Map.of("biz", Map.of("min.insync.replicas", "2")));

        ClusterInspectionSnapshot s = port.read(CLUSTER);

        assertTrue(s.getHealth().isSuccess());
        assertEquals(1, s.getHealth().getControllerId());
        assertEquals(Map.of(0, 2, 1, 1), s.getHealth().getLeaderDistribution());
        assertEquals(5, s.getHealth().getInSyncReplicas());
        assertEquals(2, s.getTopics().size());
        assertEquals(3, s.getTopics().get(0).getReplicationFactor());
        assertEquals(1, s.getPartitionIssues().size());
        assertEquals("__consumer_offsets", s.getPartitionIssues().get(0).getTopic());
        assertEquals(List.of(0), s.getPartitionIssues().get(0).getIsr());
        assertEquals(1, s.getGroupLag().size());
        assertEquals(10L, s.getGroupLag().get(0).getTotalLag());
        assertEquals(1, s.getGroupLag().get(0).getMemberCount());
        assertEquals("2", s.getTopicConfigs().get("biz").get("min.insync.replicas"));
        assertEquals(2, s.getReassignments());
        verify(topicModule).getTopicsConfigs(eq(CLUSTER), argThat((Collection<String> c) -> c.equals(List.of("biz"))));
    }

    @Test
    void readDegradesToDefaultsWhenCalledModulesFail() {
        when(telemetrySamplePort.readHealthSample(CLUSTER)).thenThrow(new RuntimeException("down"));
        when(topicModule.getTopicsOverview(CLUSTER)).thenThrow(new RuntimeException("down"));
        when(telemetryModule.getPartitionIssues(CLUSTER)).thenThrow(new RuntimeException("down"));
        when(consumerGroupModule.listConsumerGroupsWithOffsets(CLUSTER)).thenThrow(new RuntimeException("down"));
        when(topicModule.getTopicsConfigs(anyString(), anyCollection())).thenThrow(new RuntimeException("down"));
        when(admin.listPartitionReassignments()).thenThrow(new RuntimeException("down"));

        ClusterInspectionSnapshot s = port.read(CLUSTER);

        assertFalse(s.getHealth().isSuccess());
        assertTrue(s.getTopics().isEmpty());
        assertTrue(s.getPartitionIssues().isEmpty());
        assertTrue(s.getGroupLag().isEmpty());
        assertTrue(s.getTopicConfigs().isEmpty());
        assertEquals(0, s.getReassignments());
    }
}
