package cn.com.cintel.kafkamonitor.service.telemetry;

import cn.com.cintel.kafkamonitor.common.ClusterScopedCache;
import cn.com.cintel.kafkamonitor.metrics.MetricsSnapshotStore;
import cn.com.cintel.kafkamonitor.service.KafkaAdminService;
import cn.com.cintel.kafkamonitor.service.admin.DefaultAdminCall;
import cn.com.cintel.kafkamonitor.service.admin.TelemetryModule;
import cn.com.cintel.kafkamonitor.service.admin.TopicModule;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.MetricName;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.*;

/** mock Admin 验证 TelemetryModule 作为 port 的 typed 解码与降级，不连真实 Kafka/DB。 */
class TelemetrySamplePortTest {

    private static final String CLUSTER = "c";

    private Admin admin;
    private MetricsSnapshotStore store;
    private TelemetryModule module;

    @BeforeEach
    void setUp() {
        KafkaAdminService adminService = mock(KafkaAdminService.class);
        admin = mock(Admin.class);
        when(adminService.getAdminClient(CLUSTER)).thenReturn(admin);
        store = mock(MetricsSnapshotStore.class);
        module = new TelemetryModule(adminService, new DefaultAdminCall(), store,
                mock(TopicModule.class), new ClusterScopedCache());
    }

    @Test
    void readHealthSampleDecodesTypedFields() {
        stubSuccessfulHealth();

        HealthSample s = module.readHealthSample(CLUSTER);

        assertFalse(s.isEmpty());
        assertTrue(s.isSuccess());
        assertEquals(0, s.getControllerId());
        assertEquals("host:9092", s.getControllerHost());
        assertEquals("cluster-id", s.getClusterId());
        assertEquals(3, s.getTotalPartitions());
        assertEquals(3, s.getTotalReplicas());
        assertEquals(3, s.getInSyncReplicas());
        assertEquals(0, s.getUnderReplicatedPartitions());
        assertEquals(0, s.getOfflinePartitions());
        assertEquals(Map.of(0, 3), s.getLeaderDistribution());
    }

    @Test
    void readHealthSampleEmptyWhenAdminFails() {
        when(admin.describeCluster()).thenThrow(new RuntimeException("broker down"));

        HealthSample s = module.readHealthSample(CLUSTER);

        assertTrue(s.isEmpty());
    }

    @Test
    void healthSampleDefaultsForMissingKeys() {
        HealthSample s = HealthSample.fromMap(Map.of("success", true));

        assertFalse(s.isEmpty());
        assertEquals(-1, s.getControllerId());
        assertEquals(0, s.getUnderReplicatedPartitions());
        assertEquals(0, s.getOfflinePartitions());
        assertEquals(0, s.getTotalPartitions());
        assertEquals(0, s.getTotalReplicas());
        assertEquals(0, s.getInSyncReplicas());
        assertTrue(s.getLeaderDistribution().isEmpty());
    }

    @Test
    void healthSampleEmptyWhenSuccessNotTrue() {
        assertTrue(HealthSample.fromMap(null).isEmpty());
        assertTrue(HealthSample.fromMap(Map.of("success", false, "controllerId", 1)).isEmpty());
        assertTrue(HealthSample.fromMap(Map.of("controllerId", 1)).isEmpty());
    }

    @Test
    void readPerformanceSampleDecodesTypedFields() {
        Map<MetricName, Metric> metrics = new HashMap<>();
        putMetric(metrics, "request-latency-avg", 12.5);
        putMetric(metrics, "request-latency-max", 30.0);
        putMetric(metrics, "io-ratio", 0.2);
        putMetric(metrics, "io-wait-ratio", 0.1);
        putMetric(metrics, "connection-count", 5.0);
        putMetric(metrics, "connection-creation-rate", 1.5);
        doReturn(metrics).when(admin).metrics();
        DescribeClusterResult clusterResult = mock(DescribeClusterResult.class);
        when(clusterResult.nodes()).thenReturn(KafkaFuture.completedFuture(List.of(new Node(0, "h", 9092))));
        when(admin.describeCluster()).thenReturn(clusterResult);

        PerformanceSample s = module.readPerformanceSample(CLUSTER);

        assertFalse(s.isEmpty());
        assertEquals(12.5, s.getRequestLatencyAvg());
        assertEquals(30.0, s.getRequestLatencyMax());
        assertEquals(0.2, s.getIoRatio());
        assertEquals(0.1, s.getIoWaitRatio());
        assertEquals(5.0, s.getConnectionCount());
        assertEquals(1.5, s.getConnectionCreationRate());
    }

    @Test
    void readPerformanceSampleEmptyWhenAdminFails() {
        when(admin.metrics()).thenThrow(new RuntimeException("broker down"));

        PerformanceSample s = module.readPerformanceSample(CLUSTER);

        assertTrue(s.isEmpty());
    }

    @Test
    void performanceSampleDefaultsAndEmpty() {
        PerformanceSample s = PerformanceSample.fromMap(Map.of("success", true, "data", Map.of()));
        assertFalse(s.isEmpty());
        assertNull(s.getRequestLatencyAvg());
        assertNull(s.getConnectionCount());

        assertTrue(PerformanceSample.fromMap(null).isEmpty());
        assertTrue(PerformanceSample.fromMap(Map.of("success", false)).isEmpty());
        assertTrue(PerformanceSample.fromMap(Map.of("success", true, "data", "bad")).isEmpty());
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

    private static void putMetric(Map<MetricName, Metric> map, String name, double value) {
        MetricName mn = mock(MetricName.class);
        when(mn.name()).thenReturn(name);
        Metric m = mock(Metric.class);
        when(m.metricValue()).thenReturn(value);
        map.put(mn, m);
    }
}
