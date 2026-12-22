package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot;
import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot.ClusterHealthSnapshot;
import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot.GroupLagSnapshot;
import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot.TopicSnapshot;
import cn.com.cintel.kafkamonitor.dto.InspectionDimensionResult;
import cn.com.cintel.kafkamonitor.dto.InspectionItemConfigView;
import cn.com.cintel.kafkamonitor.dto.InspectionItemResult;
import cn.com.cintel.kafkamonitor.dto.InspectionReportResult;
import cn.com.cintel.kafkamonitor.dto.InspectionThreshold;
import cn.com.cintel.kafkamonitor.entity.BrokerNode;
import cn.com.cintel.kafkamonitor.metrics.MetricsSnapshotStore;
import cn.com.cintel.kafkamonitor.repository.AlertEventRepository;
import cn.com.cintel.kafkamonitor.repository.BrokerNodeRepository;
import cn.com.cintel.kafkamonitor.repository.InspectionItemRepository;
import cn.com.cintel.kafkamonitor.repository.InspectionReportRepository;
import cn.com.cintel.kafkamonitor.service.admin.ClusterReadPort;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static cn.com.cintel.kafkamonitor.metrics.MetricsCatalog.PERF_LATENCY_AVG;
import static cn.com.cintel.kafkamonitor.metrics.MetricsCatalog.PERF_LATENCY_MAX;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * InspectionService 单测：通过 mock ClusterReadPort + 固定 Clock 驱动评分，
 * 不启动 Spring Context、不连 DB / Kafka。
 */
class InspectionServiceTest {

    private static final String CLUSTER = "test-cluster";
    private static final LocalDateTime FIXED_TIME = LocalDateTime.of(2026, 12, 22, 12, 0, 0);
    private static final Clock FIXED_CLOCK = Clock.fixed(
            Instant.parse("2026-12-22T12:00:00Z"), ZoneId.of("UTC"));

    private ClusterReadPort port;
    private MetricsSnapshotStore store;
    private AlertEventRepository alertEventRepository;
    private BrokerNodeRepository brokerNodeRepository;
    private InspectionReportRepository reportRepository;
    private InspectionService service;

    @BeforeEach
    void setUp() {
        port = mock(ClusterReadPort.class);
        store = mock(MetricsSnapshotStore.class);
        alertEventRepository = mock(AlertEventRepository.class);
        brokerNodeRepository = mock(BrokerNodeRepository.class);
        reportRepository = mock(InspectionReportRepository.class);
        InspectionItemRepository itemRepository = mock(InspectionItemRepository.class);
        InspectionConfigService configService = mock(InspectionConfigService.class);
        PlatformTransactionManager tx = mock(PlatformTransactionManager.class);
        when(tx.getTransaction(any())).thenReturn(new SimpleTransactionStatus());

        when(configService.loadConfigs()).thenReturn(configs());
        when(port.read(CLUSTER)).thenReturn(healthySnapshot());
        when(brokerNodeRepository.findByClusterName(CLUSTER)).thenReturn(List.of(
                BrokerNode.builder().brokerId(0).status("online").build(),
                BrokerNode.builder().brokerId(1).status("online").build()));
        when(alertEventRepository.countByClusterNameAndStatus(CLUSTER, "FIRING")).thenReturn(0L);
        when(store.latestDoubleOrNull(CLUSTER, PERF_LATENCY_AVG, "cluster")).thenReturn(10.0);
        when(store.latestDoubleOrNull(CLUSTER, PERF_LATENCY_MAX, "cluster")).thenReturn(20.0);
        when(reportRepository.save(any())).thenAnswer(inv -> inv.getArgument(0));

        service = new InspectionService(port, brokerNodeRepository, store, alertEventRepository,
                reportRepository, itemRepository, configService, tx, FIXED_CLOCK);
    }

    /** 全健康快照：3 副本业务 Topic + 稳定消费组 + 均衡 Leader 分布。 */
    private static ClusterInspectionSnapshot healthySnapshot() {
        return ClusterInspectionSnapshot.builder()
                .health(ClusterHealthSnapshot.builder()
                        .controllerId(0).controllerHost("127.0.0.1:9092").clusterId("cid-1")
                        .underReplicatedPartitions(0).offlinePartitions(0)
                        .totalReplicas(4).inSyncReplicas(4)
                        .leaderDistribution(Map.of(0, 2, 1, 2))
                        .success(true).build())
                .topics(List.of(TopicSnapshot.builder()
                        .name("biz-topic").internal(false).replicationFactor(3)
                        .partitionCount(4).totalMessages(1000)
                        .consumerGroupCount(1).totalLag(100).build()))
                .partitionIssues(List.of())
                .groupLag(List.of(GroupLagSnapshot.builder()
                        .groupId("g1").state("Stable").totalLag(100).memberCount(1).build()))
                .topicConfigs(Map.of("biz-topic", Map.of(
                        "min.insync.replicas", "2",
                        "unclean.leader.election.enable", "false")))
                .reassignments(0)
                .build();
    }

    /** 受控启用项：仅保留可由 Snapshot / BrokerNode / 告警 / 两条指标直接决定的巡检项。 */
    private static Map<String, InspectionItemConfigView> configs() {
        Map<String, InspectionItemConfigView> m = new LinkedHashMap<>();
        add(m, "CLUSTER", "CLUSTER_BROKER_ONLINE", "严重", InspectionThreshold.lower(100, 80, true));
        add(m, "CLUSTER", "CLUSTER_CONTROLLER", "严重", InspectionThreshold.none());
        add(m, "CLUSTER", "CLUSTER_ID", "严重", InspectionThreshold.none());
        add(m, "CLUSTER", "CLUSTER_UNDER_REPLICATED", "警告", InspectionThreshold.upper(0, 10, true));
        add(m, "CLUSTER", "CLUSTER_OFFLINE_PARTITION", "严重", InspectionThreshold.upper(0, 0, true));
        add(m, "CLUSTER", "CLUSTER_ISR_RATIO", "警告", InspectionThreshold.lower(99, 95, true));
        add(m, "CLUSTER", "CLUSTER_ACTIVE_ALERTS", "警告", InspectionThreshold.upper(0, 3, true));
        add(m, "CLUSTER", "CLUSTER_REASSIGNMENT_ACTIVE", "警告", InspectionThreshold.upper(0, 10, false));
        add(m, "TOPIC", "TOPIC_SINGLE_REPLICA", "警告", InspectionThreshold.upper(0, 5, true));
        add(m, "TOPIC", "TOPIC_RF_LT_MIN_ISR", "严重", InspectionThreshold.upper(0, 0, true));
        add(m, "TOPIC", "TOPIC_INTERNAL_HEALTH", "警告", InspectionThreshold.upper(0, 0, false));
        add(m, "TOPIC", "TOPIC_PARTITION_BALANCE", "提示", InspectionThreshold.upper(20, 50, true));
        add(m, "TOPIC", "TOPIC_UNCLEAN_LEADER", "严重", InspectionThreshold.upper(0, 0, true));
        add(m, "GROUP", "GROUP_TOP_LAG", "警告", InspectionThreshold.upper(1000, 10000, true));
        add(m, "GROUP", "GROUP_REBALANCE_ACTIVE", "警告", InspectionThreshold.upper(0, 0, false));
        add(m, "GROUP", "GROUP_NO_CONSUMER_LAG", "严重", InspectionThreshold.upper(0, 0, true));
        add(m, "PERF", "PERF_REQUEST_LATENCY_AVG", "警告", InspectionThreshold.upper(50, 200, true));
        add(m, "PERF", "PERF_REQUEST_LATENCY_MAX", "警告", InspectionThreshold.upper(200, 1000, true));
        return m;
    }

    private static void add(Map<String, InspectionItemConfigView> m, String cat,
                            String code, String severity, InspectionThreshold threshold) {
        m.put(code, InspectionItemConfigView.builder()
                .itemCode(code).itemName(code).category(cat).categoryName(cat)
                .enabled(true).severity(severity).threshold(threshold)
                .thresholdText(threshold.describe("")).suggestion("-").build());
    }

    private static InspectionItemResult item(InspectionReportResult r, String code) {
        return r.getDimensions().stream()
                .flatMap(d -> d.getItems().stream())
                .filter(i -> code.equals(i.getItemCode()))
                .findFirst().orElseThrow();
    }

    private static InspectionDimensionResult dim(InspectionReportResult r, String code) {
        return r.getDimensions().stream()
                .filter(d -> code.equals(d.getCode()))
                .findFirst().orElseThrow();
    }

    @Test
    void healthySnapshotScoresFullMarksAndUsesFixedClock() {
        InspectionReportResult r = service.runInspection(CLUSTER, "MANUAL", "REALTIME");

        assertEquals(18, r.getTotalItems());
        assertEquals(18, r.getPassedCount());
        assertEquals(100, r.getScore());
        assertEquals("EXCELLENT", r.getGrade());
        assertFalse(r.isCapped());
        assertEquals(100, dim(r, "CLUSTER").getScore());
        assertEquals(100, dim(r, "TOPIC").getScore());
        assertEquals(100, dim(r, "GROUP").getScore());
        assertEquals(100, dim(r, "PERF").getScore());
        assertEquals("INS-20261222120000", r.getReportNo());
        assertEquals(FIXED_TIME, r.getStartTime());
        assertEquals(FIXED_TIME, r.getEndTime());
        assertEquals("PASS", item(r, "CLUSTER_CONTROLLER").getStatus());
        assertEquals("Broker-0 (127.0.0.1:9092)", item(r, "CLUSTER_CONTROLLER").getMetricValue());
        verify(port).read(CLUSTER);
    }

    @Test
    void criticalFailInTopicDimensionCapsTotalScoreAt74() {
        ClusterInspectionSnapshot bad = healthySnapshot().toBuilder()
                .topicConfigs(Map.of("biz-topic", Map.of(
                        "min.insync.replicas", "4",
                        "unclean.leader.election.enable", "true")))
                .build();
        when(port.read(CLUSTER)).thenReturn(bad);

        InspectionReportResult r = service.runInspection(CLUSTER, "MANUAL", "REALTIME");

        assertEquals("FAIL", item(r, "TOPIC_RF_LT_MIN_ISR").getStatus());
        assertEquals("FAIL", item(r, "TOPIC_UNCLEAN_LEADER").getStatus());
        assertEquals(2, dim(r, "TOPIC").getFailedCount());
        assertEquals(60, dim(r, "TOPIC").getScore());
        // 加权原始分 92，但存在「严重」级 FAIL，封顶 74
        assertTrue(r.isCapped());
        assertEquals(74, r.getScore());
        assertEquals("WARN", r.getGrade());
    }

    @Test
    void thresholdBoundariesDistinguishPassWarnFail() {
        // ISR 比例 lower(99,95)：99% 通过、98% 警告、94% 失败；GROUP_TOP_LAG upper(1000,10000) 边界
        ClusterInspectionSnapshot warn = healthySnapshot().toBuilder()
                .health(healthySnapshot().getHealth().toBuilder()
                        .totalReplicas(100).inSyncReplicas(98).build())
                .groupLag(List.of(GroupLagSnapshot.builder()
                        .groupId("g1").state("Stable").totalLag(10000).memberCount(1).build()))
                .build();
        InspectionReportResult wr = runWith(warn);
        assertEquals("WARN", item(wr, "CLUSTER_ISR_RATIO").getStatus());
        assertEquals("WARN", item(wr, "GROUP_TOP_LAG").getStatus());
        assertFalse(wr.isCapped());

        ClusterInspectionSnapshot pass = warn.toBuilder()
                .health(warn.getHealth().toBuilder().inSyncReplicas(99).build())
                .groupLag(List.of(GroupLagSnapshot.builder()
                        .groupId("g1").state("Stable").totalLag(1000).memberCount(1).build()))
                .build();
        InspectionReportResult pr = runWith(pass);
        assertEquals("PASS", item(pr, "CLUSTER_ISR_RATIO").getStatus());
        assertEquals("PASS", item(pr, "GROUP_TOP_LAG").getStatus());

        ClusterInspectionSnapshot fail = warn.toBuilder()
                .health(warn.getHealth().toBuilder().inSyncReplicas(94).build())
                .groupLag(List.of(GroupLagSnapshot.builder()
                        .groupId("g1").state("PreparingRebalance").totalLag(10001).memberCount(0).build()))
                .build();
        InspectionReportResult fr = runWith(fail);
        assertEquals("FAIL", item(fr, "CLUSTER_ISR_RATIO").getStatus());
        assertEquals("FAIL", item(fr, "GROUP_TOP_LAG").getStatus());
        assertEquals("FAIL", item(fr, "GROUP_NO_CONSUMER_LAG").getStatus());
        assertTrue(fr.isCapped());
        assertEquals(74, fr.getScore());
    }

    private InspectionReportResult runWith(ClusterInspectionSnapshot s) {
        when(port.read(CLUSTER)).thenReturn(s);
        return service.runInspection(CLUSTER, "MANUAL", "REALTIME");
    }
}
