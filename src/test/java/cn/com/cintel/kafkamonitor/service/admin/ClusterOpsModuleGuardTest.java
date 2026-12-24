package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.service.KafkaAdminService;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.MemberAssignment;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** 纯 guard 单测：无活跃成员校验的两个调用点与文案逐字保真（ADR-0080，零 Spring 上下文）。 */
class ClusterOpsModuleGuardTest {

    private static final String CLUSTER = "c";
    private static final String GROUP = "g1";
    private static final TopicPartition TP = new TopicPartition("t", 0);

    private Admin admin;
    private WriteGateway writeGateway;
    private ConsumerGroupModule consumerGroupModule;
    private ClusterOpsModule module;

    @BeforeEach
    void setUp() throws Exception {
        KafkaAdminService adminService = mock(KafkaAdminService.class);
        writeGateway = mock(WriteGateway.class);
        consumerGroupModule = mock(ConsumerGroupModule.class);
        module = new ClusterOpsModule(writeGateway, adminService, mock(TopicModule.class),
                consumerGroupModule, mock(PartitionSnapshotReader.class));
        admin = mock(Admin.class);
        when(adminService.getAdminClient(CLUSTER)).thenReturn(admin);

        KafkaFutureImpl<Map<TopicPartition, OffsetAndMetadata>> committed = new KafkaFutureImpl<>();
        committed.complete(Map.of(TP, new OffsetAndMetadata(5)));
        ListConsumerGroupOffsetsResult offsetsResult = mock(ListConsumerGroupOffsetsResult.class);
        when(offsetsResult.partitionsToOffsetAndMetadata()).thenReturn(committed);
        when(admin.listConsumerGroupOffsets(GROUP)).thenReturn(offsetsResult);
        when(admin.listOffsets(anyMap())).thenAnswer(invocation -> {
            KafkaFutureImpl<ListOffsetsResult.ListOffsetsResultInfo> info = new KafkaFutureImpl<>();
            info.complete(new ListOffsetsResult.ListOffsetsResultInfo(10, 0, Optional.empty()));
            return new ListOffsetsResult(Map.of(TP, info));
        });
    }

    @Test
    void resetOffsetsRejectsActiveMembersWithExactOriginalMessage() throws Exception {
        describe(member("m1"), member("m2"));

        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () ->
                module.resetConsumerGroupOffsets(CLUSTER, GROUP,
                        new OpsRequestCodec.ResetOffsetsRequest("LATEST", null, null, List.of()), false));

        assertEquals("消费组仍有 2 个活跃成员，请先停止所有消费者实例后再重置位点", ex.getMessage());
        verify(writeGateway, never()).alterConsumerGroupOffsets(anyString(), anyString(), anyMap());
        verifyNoInteractions(consumerGroupModule);
    }

    @Test
    void deleteGroupRejectsActiveMembersWithExactOriginalMessage() throws Exception {
        describe(member("m1"));

        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                () -> module.deleteConsumerGroup(CLUSTER, GROUP));

        assertEquals("消费组仍有 1 个活跃成员，请先停止所有消费者实例后再删除", ex.getMessage());
        verify(writeGateway, never()).deleteConsumerGroups(anyString(), anyCollection());
        verifyNoInteractions(consumerGroupModule);
    }

    @Test
    void deleteGroupAllowsNullAndEmptyMembers() throws Exception {
        describeMembers(null);
        module.deleteConsumerGroup(CLUSTER, GROUP);
        describeMembers(List.of());
        module.deleteConsumerGroup(CLUSTER, GROUP);

        verify(writeGateway, times(2)).deleteConsumerGroups(CLUSTER, List.of(GROUP));
        verify(consumerGroupModule, times(2)).invalidateCache(CLUSTER);
    }

    private void describe(MemberDescription... members) throws Exception {
        describeMembers(members == null ? null : List.of(members));
    }

    private void describeMembers(Collection<MemberDescription> members) throws Exception {
        ConsumerGroupDescription desc = new ConsumerGroupDescription(
                GROUP, true, members, "range", ConsumerGroupState.STABLE, Node.noNode());
        KafkaFutureImpl<ConsumerGroupDescription> future = new KafkaFutureImpl<>();
        future.complete(desc);
        when(admin.describeConsumerGroups(anyCollection()))
                .thenReturn(new DescribeConsumerGroupsResult(Map.of(GROUP, future)));
    }

    private static MemberDescription member(String id) {
        return new MemberDescription(id, Optional.of(id), "client", "127.0.0.1", new MemberAssignment(Set.of()));
    }
}
