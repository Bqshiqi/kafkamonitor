package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.common.ClusterScopedCache;
import cn.com.cintel.kafkamonitor.event.ClusterConfigChangedEvent;
import cn.com.cintel.kafkamonitor.metrics.MetricsSnapshotStore;
import cn.com.cintel.kafkamonitor.service.KafkaAdminService;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.DescribeLogDirsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.LogDirDescription;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class TelemetryModuleTest {

    private static final String CLUSTER = "c";

    private KafkaAdminService adminService;
    private Admin admin;
    private ClusterScopedCache cache;
    private TelemetryModule module;

    @BeforeEach
    void setUp() {
        adminService = mock(KafkaAdminService.class);
        admin = mock(Admin.class);
        when(adminService.getAdminClient(CLUSTER)).thenReturn(admin);
        cache = new ClusterScopedCache();
        module = new TelemetryModule(adminService, new DefaultAdminCall(),
                mock(MetricsSnapshotStore.class), mock(TopicModule.class), cache);
    }

    /** 模拟 Spring 把同一事件广播给两个监听器（本模块清时序缓存 + Cache 清三个纯 TTL 缓存）。 */
    private void fireConfigChanged(ClusterConfigChangedEvent event) {
        module.onClusterConfigChanged(event);
        cache.onClusterConfigChanged(event);
    }

    // ---------- 失败降级：health -> success:false ----------

    @Test
    void healthFailureReturnsSuccessFalse() {
        when(admin.describeCluster()).thenThrow(new RuntimeException("broker down"));

        Map<String, Object> health = module.getClusterHealth(CLUSTER);

        assertEquals(false, health.get("success"));
        assertNotNull(health.get("error"));
    }

    // ---------- 失败降级：分区问题 -> 空列表 ----------

    @Test
    void partitionIssuesFailureReturnsEmptyList() {
        when(admin.listTopics()).thenThrow(new RuntimeException("broker down"));

        List<Map<String, Object>> issues = module.getPartitionIssues(CLUSTER);

        assertNotNull(issues);
        assertTrue(issues.isEmpty());
    }

    // ---------- 缓存命中与事件清缓存 ----------

    @Test
    void healthCacheHitSkipsSecondAdminCallAndEventInvalidates() {
        stubSuccessfulHealth();

        Map<String, Object> first = module.getClusterHealth(CLUSTER);
        assertEquals(true, first.get("success"));
        assertEquals(3, first.get("totalPartitions"));

        module.getClusterHealth(CLUSTER);
        verify(admin, times(1)).describeCluster();

        fireConfigChanged(new ClusterConfigChangedEvent(CLUSTER));
        module.getClusterHealth(CLUSTER);
        verify(admin, times(2)).describeCluster();
    }

    @Test
    void partitionIssuesCacheHitSkipsSecondAdminCall() {
        stubSuccessfulHealth();

        assertTrue(module.getPartitionIssues(CLUSTER).isEmpty());
        assertTrue(module.getPartitionIssues(CLUSTER).isEmpty());
        verify(admin, times(1)).listTopics();
    }

    @Test
    void configChangedEventClearsDiskCacheForOldAndNewName() {
        Admin newClient = mock(Admin.class);
        Admin oldClient = mock(Admin.class);
        when(adminService.getAdminClient("new")).thenReturn(newClient);
        when(adminService.getAdminClient("old")).thenReturn(oldClient);
        stubDiskOn(newClient, 50.0);
        stubDiskOn(oldClient, 10.0);

        assertEquals(50.0, module.getDiskUsagePercent("new"));
        assertEquals(10.0, module.getDiskUsagePercent("old"));
        verify(newClient, times(1)).describeLogDirs(anyCollection());
        verify(oldClient, times(1)).describeLogDirs(anyCollection());

        fireConfigChanged(new ClusterConfigChangedEvent("new", "old"));

        assertEquals(50.0, module.getDiskUsagePercent("new"));
        assertEquals(10.0, module.getDiskUsagePercent("old"));
        verify(newClient, times(2)).describeLogDirs(anyCollection());
        verify(oldClient, times(2)).describeLogDirs(anyCollection());
    }

    // ---------- stubs ----------

    private void stubSuccessfulHealth() {
        DescribeClusterResult clusterResult = mock(DescribeClusterResult.class);
        when(clusterResult.controller()).thenReturn(KafkaFuture.completedFuture(new Node(0, "host", 9092)));
        when(clusterResult.clusterId()).thenReturn(KafkaFuture.completedFuture("cluster-id"));
        when(admin.describeCluster()).thenReturn(clusterResult);

        ListTopicsResult listResult = mock(ListTopicsResult.class);
        when(listResult.names()).thenReturn(KafkaFuture.completedFuture(Set.of("t")));
        when(admin.listTopics()).thenReturn(listResult);

        Node node = new Node(0, "host", 9092);
        TopicPartitionInfo p0 = new TopicPartitionInfo(0, node, List.of(node), List.of(node));
        TopicPartitionInfo p1 = new TopicPartitionInfo(1, node, List.of(node), List.of(node));
        TopicPartitionInfo p2 = new TopicPartitionInfo(2, node, List.of(node), List.of(node));
        TopicDescription td = new TopicDescription("t", false, List.of(p0, p1, p2));
        DescribeTopicsResult describeResult = mock(DescribeTopicsResult.class);
        when(describeResult.topicNameValues()).thenReturn(Map.of("t", KafkaFuture.completedFuture(td)));
        when(admin.describeTopics(anyCollection())).thenReturn(describeResult);
    }

    private void stubDiskOn(Admin client, double percent) {
        DescribeClusterResult clusterResult = mock(DescribeClusterResult.class);
        when(clusterResult.nodes()).thenReturn(KafkaFuture.completedFuture(List.of(new Node(0, "h", 9092))));
        when(client.describeCluster()).thenReturn(clusterResult);

        LogDirDescription dir = mock(LogDirDescription.class);
        when(dir.totalBytes()).thenReturn(OptionalLong.of(100));
        when(dir.usableBytes()).thenReturn(OptionalLong.of((long) (100 - percent)));
        Map<Integer, Map<String, LogDirDescription>> all = Map.of(0, Map.of("/data", dir));
        DescribeLogDirsResult logDirsResult = mock(DescribeLogDirsResult.class);
        when(logDirsResult.allDescriptions()).thenReturn(KafkaFuture.completedFuture(all));
        when(client.describeLogDirs(anyCollection())).thenReturn(logDirsResult);
    }
}
