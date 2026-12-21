package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.dto.ConsumerGroupInfo;
import cn.com.cintel.kafkamonitor.event.ClusterConfigChangedEvent;
import cn.com.cintel.kafkamonitor.service.KafkaAdminService;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class ConsumerGroupModuleTest {

    private static final String CLUSTER = "c";
    private static final TopicPartition TP = new TopicPartition("t", 0);

    private KafkaAdminService adminService;
    private Admin admin;
    private ConsumerGroupModule module;

    @BeforeEach
    void setUp() {
        adminService = mock(KafkaAdminService.class);
        admin = mock(Admin.class);
        when(adminService.getAdminClient(CLUSTER)).thenReturn(admin);
        module = new ConsumerGroupModule(adminService, new DefaultAdminCall());
    }

    // ---------- 成功路径：三轮请求合并、lag=Math.max(0,..)、assignments 差异 ----------

    @Test
    void listWithOffsetsMergesThreeRoundsAndClampsLagAtZero() {
        stubSuccessfulReads();

        List<ConsumerGroupInfo> groups = module.listConsumerGroupsWithOffsets(CLUSTER);

        assertEquals(1, groups.size());
        ConsumerGroupInfo g = groups.get(0);
        assertEquals("g1", g.getGroupId());
        assertEquals(1, g.getMembers().size());
        assertNull(g.getMembers().get(0).getAssignments(), "批量列表不应带 assignments");
        assertEquals(1, g.getOffsets().size());
        ConsumerGroupInfo.TopicOffsetInfo o = g.getOffsets().get(0);
        assertEquals("t", o.getTopic());
        assertEquals(5L, o.getCurrentOffset());
        assertEquals(2L, o.getLogEndOffset());
        assertEquals(0L, o.getLag(), "logEnd < current 时 lag 应收敛为 0");

        verify(admin).describeConsumerGroups(any());
        verify(admin).listConsumerGroupOffsets(anyMap());
        verify(admin).listOffsets(anyMap());
    }

    @Test
    void detailIncludesAssignmentsAndClampsLagAtZero() throws Exception {
        stubSuccessfulReads();

        ConsumerGroupInfo detail = module.getConsumerGroupDetail(CLUSTER, "g1");

        assertEquals("g1", detail.getGroupId());
        assertEquals(List.of("t-0"), detail.getMembers().get(0).getAssignments());
        assertEquals(0L, detail.getOffsets().get(0).getLag());
    }

    // ---------- 失败熔断：超时后 60s 内不再发 Admin 请求 ----------

    @Test
    void failureEntersCooldownAndSkipsAdminRequests() throws Exception {
        stubFailingListGroups();

        assertThrows(ExecutionException.class, () -> module.listConsumerGroups(CLUSTER));
        assertThrows(ExecutionException.class, () -> module.listConsumerGroups(CLUSTER));

        verify(admin, times(1)).listConsumerGroups(any(ListConsumerGroupsOptions.class));
    }

    // ---------- 事件清缓存后重新发请求 ----------

    @Test
    void configChangedEventClearsCooldownAndTriggersNewRequest() throws Exception {
        stubFailingListGroups();
        assertThrows(ExecutionException.class, () -> module.listConsumerGroups(CLUSTER));
        verify(admin, times(1)).listConsumerGroups(any(ListConsumerGroupsOptions.class));

        stubSuccessfulListGroups();
        module.onClusterConfigChanged(new ClusterConfigChangedEvent(CLUSTER));

        List<ConsumerGroupInfo> groups = module.listConsumerGroups(CLUSTER);
        assertEquals(1, groups.size());
        assertEquals("g1", groups.get(0).getGroupId());
        verify(admin, times(2)).listConsumerGroups(any(ListConsumerGroupsOptions.class));
    }

    // ---------- stubs ----------

    private void stubSuccessfulReads() {
        stubSuccessfulListGroups();

        MemberDescription member = new MemberDescription("m1", "client1", "host1",
                new MemberAssignment(java.util.Set.of(TP)));
        ConsumerGroupDescription description = new ConsumerGroupDescription(
                "g1", false, List.of(member), "range", ConsumerGroupState.STABLE, Node.noNode());
        DescribeConsumerGroupsResult describeResult =
                new DescribeConsumerGroupsResult(Map.of("g1", KafkaFuture.completedFuture(description)));
        when(admin.describeConsumerGroups(any())).thenReturn(describeResult);

        ListConsumerGroupOffsetsResult offsetsResult = mock(ListConsumerGroupOffsetsResult.class);
        when(offsetsResult.partitionsToOffsetAndMetadata("g1"))
                .thenReturn(KafkaFuture.completedFuture(Map.of(TP, new OffsetAndMetadata(5L))));
        when(admin.listConsumerGroupOffsets(anyMap())).thenReturn(offsetsResult);

        ListOffsetsResult.ListOffsetsResultInfo info =
                new ListOffsetsResult.ListOffsetsResultInfo(2L, -1L, Optional.empty());
        ListOffsetsResult listOffsetsResult =
                new ListOffsetsResult(Map.of(TP, KafkaFuture.completedFuture(info)));
        when(admin.listOffsets(anyMap())).thenReturn(listOffsetsResult);
    }

    private void stubSuccessfulListGroups() {
        ListConsumerGroupsResult result = mock(ListConsumerGroupsResult.class);
        when(result.all()).thenReturn(
                KafkaFuture.completedFuture(List.of(new ConsumerGroupListing("g1", false))));
        when(admin.listConsumerGroups(any(ListConsumerGroupsOptions.class))).thenReturn(result);
    }

    private void stubFailingListGroups() {
        ListConsumerGroupsResult result = mock(ListConsumerGroupsResult.class);
        KafkaFutureImpl<Collection<ConsumerGroupListing>> future = new KafkaFutureImpl<>();
        future.completeExceptionally(new TimeoutException("timeout"));
        when(result.all()).thenReturn(future);
        when(admin.listConsumerGroups(any(ListConsumerGroupsOptions.class))).thenReturn(result);
    }
}
