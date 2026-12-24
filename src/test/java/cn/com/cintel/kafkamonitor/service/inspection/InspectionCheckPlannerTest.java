package cn.com.cintel.kafkamonitor.service.inspection;

import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot;
import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot.ClusterHealthSnapshot;
import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot.GroupLagSnapshot;
import cn.com.cintel.kafkamonitor.dto.ClusterInspectionSnapshot.TopicSnapshot;
import cn.com.cintel.kafkamonitor.dto.InspectionItemConfigView;
import cn.com.cintel.kafkamonitor.dto.InspectionItemResult;
import cn.com.cintel.kafkamonitor.dto.InspectionThreshold;
import cn.com.cintel.kafkamonitor.metrics.MetricsCatalog;
import cn.com.cintel.kafkamonitor.service.inspection.InspectionCatalog.DefaultItem;
import cn.com.cintel.kafkamonitor.service.inspection.InspectionMetricWindow.Sample;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static cn.com.cintel.kafkamonitor.metrics.MetricsCatalog.*;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionCatalog.Code.*;
import static org.junit.jupiter.api.Assertions.*;

/** InspectionCheckPlanner 纯单测：29 项推导、边界、配置禁用与状态判定（无 Spring/DB/时钟）。 */
class InspectionCheckPlannerTest {

    private static final String CLUSTER = "c1";

    private static Map<String, InspectionItemConfigView> defaults() {
        Map<String, InspectionItemConfigView> m = new LinkedHashMap<>();
        for (DefaultItem d : InspectionCatalog.defaults()) {
            m.put(d.code(), view(d.code(), d.categoryName(), d.severity(), d.suggestion(),
                    true, d.threshold(), d.threshold().describe(d.unit())));
        }
        return m;
    }

    private static InspectionItemConfigView view(String code, String catName, String severity,
                                                 String suggestion, boolean enabled,
                                                 InspectionThreshold threshold, String thresholdText) {
        return InspectionItemConfigView.builder()
                .itemCode(code).itemName(code).categoryName(catName).severity(severity)
                .suggestion(suggestion).enabled(enabled).threshold(threshold)
                .thresholdText(thresholdText).weight(BigDecimal.ONE).build();
    }

    private static Map<String, Double> healthyMetrics() {
        Map<String, Double> m = new HashMap<>();
        m.put(DISK_USAGE, 50.0);
        m.put(PERF_CONN_COUNT, 10.0);
        m.put(CONSUMER_LAG_TOTAL, 0.0);
        m.put(PRODUCE_RATE_TOTAL, 100.0);
        m.put(CONSUME_RATE_TOTAL, 100.0);
        m.put(PERF_LATENCY_AVG, 10.0);
        m.put(PERF_LATENCY_MAX, 20.0);
        m.put(PERF_IO_RATIO, 0.2);
        m.put(PERF_IO_WAIT_RATIO, 0.1);
        m.put(MetricsCatalog.PERF_CONN_RATE, 5.0);
        return m;
    }

    private static ClusterInspectionSnapshot healthySnapshot() {
        return ClusterInspectionSnapshot.builder()
                .health(ClusterHealthSnapshot.builder()
                        .controllerId(0).controllerHost("broker-0").clusterId("cid-1")
                        .underReplicatedPartitions(0).offlinePartitions(0)
                        .totalReplicas(4).inSyncReplicas(4)
                        .leaderDistribution(Map.of(0, 2, 1, 2)).success(true).build())
                .topics(List.of(TopicSnapshot.builder()
                        .name("biz-topic").replicationFactor(3).partitionCount(4).build()))
                .partitionIssues(List.of())
                .groupLag(List.of(GroupLagSnapshot.builder()
                        .groupId("g1").state("Stable").totalLag(100).memberCount(1).build()))
                .topicConfigs(Map.of("biz-topic", Map.of(
                        "min.insync.replicas", "2", "unclean.leader.election.enable", "false")))
                .reassignments(0)
                .build();
    }

    private static InspectionMetricWindow healthyWindow() {
        return new InspectionMetricWindow(Map.of("biz-topic", 10.0), 0, 0.0, 0.0);
    }

    private static InspectionObservation observation() {
        return new InspectionObservation(CLUSTER, List.of("online", "online"),
                healthySnapshot(), 0, healthyMetrics(), healthyWindow(), defaults());
    }

    private static List<InspectionItemResult> plan(InspectionObservation obs) {
        return InspectionCheckPlanner.plan(obs);
    }

    private static InspectionItemResult item(List<InspectionItemResult> items, String code) {
        return items.stream().filter(i -> code.equals(i.getItemCode())).findFirst().orElseThrow();
    }

    @Test
    void planCoversAll29DefaultsInCatalogOrder() {
        List<InspectionItemResult> items = plan(observation());

        assertEquals(29, items.size());
        List<String> codes = items.stream().map(InspectionItemResult::getItemCode).collect(Collectors.toList());
        assertEquals(29, new java.util.HashSet<>(codes).size());
        assertEquals(InspectionCatalog.defaults().stream().map(DefaultItem::code).collect(Collectors.toSet()),
                new java.util.HashSet<>(codes));
        assertEquals(29, items.stream().filter(i -> InspectionStatus.PASS.equals(i.getStatus())).count());
        assertEquals(InspectionStatus.EMPTY_TEXT, item(items, CLUSTER_CONTROLLER).getSuggestion());
        assertEquals("Broker-0 (broker-0)", item(items, CLUSTER_CONTROLLER).getMetricValue());
        assertEquals("100.0%（4/4）", item(items, CLUSTER_ISR_RATIO).getMetricValue());
        assertEquals("偏差 0.0%（最多 2 / 最少 2）", item(items, TOPIC_PARTITION_BALANCE).getMetricValue());
        assertEquals("100.0%（生产 100.0 / 消费 100.0 条/分）", item(items, GROUP_CONSUME_SLOW).getMetricValue());
    }

    @Test
    void disabledOrUnknownConfigsAreOmittedAndFieldAssemblyIsPreserved() {
        Map<String, InspectionItemConfigView> cfgs = defaults();
        cfgs.remove(CLUSTER_DISK_USAGE);
        cfgs.put(TOPIC_UNCLEAN_LEADER, view(TOPIC_UNCLEAN_LEADER, null, "严重", "手动建议",
                false, InspectionThreshold.upper(0, 0, true), "-"));

        List<InspectionItemResult> items = plan(new InspectionObservation(CLUSTER, List.of("online"),
                healthySnapshot(), 0, healthyMetrics(), healthyWindow(), cfgs));

        assertEquals(27, items.size());
        assertFalse(items.stream().anyMatch(i -> CLUSTER_DISK_USAGE.equals(i.getItemCode())));
        assertFalse(items.stream().anyMatch(i -> TOPIC_UNCLEAN_LEADER.equals(i.getItemCode())));
        assertEquals("集群与 Broker", item(items, CLUSTER_BROKER_ONLINE).getCategoryName());
        assertEquals("Topic 与副本", item(items, TOPIC_SINGLE_REPLICA).getCategoryName());
    }

    @Test
    void collectFailedWhenHealthNodesOrAlertsMissing() {
        ClusterInspectionSnapshot bad = ClusterInspectionSnapshot.builder()
                .health(ClusterHealthSnapshot.builder().success(false).build())
                .build();
        List<InspectionItemResult> items = plan(new InspectionObservation(CLUSTER, List.of(),
                bad, -1, Map.of(), healthyWindow(), defaults()));

        assertEquals(InspectionStatus.COLLECT_FAILED, item(items, CLUSTER_BROKER_ONLINE).getStatus());
        assertEquals("未获取到 Broker 节点数据", item(items, CLUSTER_BROKER_ONLINE).getMessage());
        assertEquals(InspectionStatus.COLLECT_FAILED, item(items, CLUSTER_CONTROLLER).getStatus());
        assertEquals(InspectionStatus.COLLECT_FAILED, item(items, CLUSTER_ID).getStatus());
        assertEquals(InspectionStatus.COLLECT_FAILED, item(items, CLUSTER_UNDER_REPLICATED).getStatus());
        assertEquals(InspectionStatus.COLLECT_FAILED, item(items, CLUSTER_OFFLINE_PARTITION).getStatus());
        assertEquals(InspectionStatus.COLLECT_FAILED, item(items, CLUSTER_ISR_RATIO).getStatus());
        assertEquals("未获取到集群健康信息", item(items, CLUSTER_ISR_RATIO).getMessage());
        assertEquals(InspectionStatus.COLLECT_FAILED, item(items, CLUSTER_ACTIVE_ALERTS).getStatus());
        assertEquals("未获取到告警数据", item(items, CLUSTER_ACTIVE_ALERTS).getMessage());
        assertEquals(InspectionStatus.COLLECT_FAILED, item(items, CLUSTER_DISK_USAGE).getStatus());
        assertEquals("未采集到磁盘使用率指标", item(items, CLUSTER_DISK_USAGE).getMessage());
    }

    @Test
    void thresholdBoundariesDistinguishPassWarnFail() {
        ClusterHealthSnapshot warnHealth = healthySnapshot().getHealth().toBuilder()
                .totalReplicas(100).inSyncReplicas(98).build();
        InspectionObservation warn = new InspectionObservation(CLUSTER, List.of("online"),
                healthySnapshot().toBuilder().health(warnHealth)
                        .groupLag(List.of(GroupLagSnapshot.builder()
                                .groupId("g1").state("Stable").totalLag(10000).memberCount(1).build()))
                        .build(),
                0, healthyMetrics(), healthyWindow(), defaults());
        List<InspectionItemResult> wi = plan(warn);
        assertEquals(InspectionStatus.WARN, item(wi, CLUSTER_ISR_RATIO).getStatus());
        assertEquals("存在副本未同步的情况", item(wi, CLUSTER_ISR_RATIO).getMessage());
        assertEquals(InspectionStatus.WARN, item(wi, GROUP_TOP_LAG).getStatus());

        ClusterHealthSnapshot failHealth = warnHealth.toBuilder().inSyncReplicas(94).build();
        List<InspectionItemResult> fi = plan(new InspectionObservation(CLUSTER, List.of("online"),
                warn.snapshot().toBuilder().health(failHealth)
                        .groupLag(List.of(GroupLagSnapshot.builder()
                                .groupId("g1").state("PreparingRebalance").totalLag(10001).memberCount(0).build()))
                        .build(),
                0, healthyMetrics(), healthyWindow(), defaults()));
        assertEquals(InspectionStatus.FAIL, item(fi, CLUSTER_ISR_RATIO).getStatus());
        assertEquals(InspectionStatus.FAIL, item(fi, GROUP_TOP_LAG).getStatus());
        assertEquals(InspectionStatus.FAIL, item(fi, GROUP_NO_CONSUMER_LAG).getStatus());
        assertEquals(InspectionStatus.WARN, item(fi, GROUP_REBALANCE_ACTIVE).getStatus());
        assertNotNull(item(fi, GROUP_NO_CONSUMER_LAG).getSuggestion());
        assertNotEquals(InspectionStatus.EMPTY_TEXT, item(fi, GROUP_NO_CONSUMER_LAG).getSuggestion());
    }

    @Test
    void windowDrivenItemsUseReducedWindowValues() {
        InspectionObservation noWindow = new InspectionObservation(CLUSTER, List.of("online"),
                healthySnapshot(), 0, healthyMetrics(),
                new InspectionMetricWindow(null, 0, null, null), defaults());
        List<InspectionItemResult> ni = plan(noWindow);
        assertEquals(InspectionStatus.COLLECT_FAILED, item(ni, TOPIC_NO_TRAFFIC).getStatus());
        assertEquals("近 5 分钟无速率采集数据", item(ni, TOPIC_NO_TRAFFIC).getMessage());
        assertEquals(InspectionStatus.COLLECT_FAILED, item(ni, PERF_PRODUCE_RATE).getStatus());
        assertEquals("历史数据不足，无法判断速率突降", item(ni, PERF_PRODUCE_RATE).getMessage());
        assertEquals("近 6 小时未发生重平衡", item(ni, GROUP_REBALANCE_RECENT).getMessage());

        InspectionObservation idle = new InspectionObservation(CLUSTER, List.of("online"),
                healthySnapshot(), 0, healthyMetrics(),
                new InspectionMetricWindow(Map.of("biz-topic", 0.0), 2, 0.0, 75.0), defaults());
        List<InspectionItemResult> ii = plan(idle);
        assertEquals(InspectionStatus.WARN, item(ii, TOPIC_NO_TRAFFIC).getStatus());
        assertEquals("1.0 个", item(ii, TOPIC_NO_TRAFFIC).getMetricValue());
        assertEquals(InspectionStatus.EMPTY_TEXT, item(ii, TOPIC_NO_TRAFFIC).getMessage());
        assertEquals("近 6 小时有 2 个消费组发生重平衡", item(ii, GROUP_REBALANCE_RECENT).getMessage());
        assertEquals("下降 75.0%", item(ii, PERF_CONSUME_RATE).getMetricValue());
        assertEquals(InspectionStatus.FAIL, item(ii, PERF_CONSUME_RATE).getStatus());
    }

    @Test
    void topicConfigRisksAndMaxRfCheckCap() {
        List<TopicSnapshot> many = new ArrayList<>();
        for (int i = 0; i <= InspectionCheckPlanner.MAX_RF_CONFIG_CHECK; i++) {
            many.add(TopicSnapshot.builder().name("t" + i).replicationFactor(1).build());
        }
        List<InspectionItemResult> capped = plan(new InspectionObservation(CLUSTER, List.of("online"),
                healthySnapshot().toBuilder().topics(many).build(), 0,
                healthyMetrics(), healthyWindow(), defaults()));
        assertEquals(InspectionStatus.COLLECT_FAILED, item(capped, TOPIC_RF_LT_MIN_ISR).getStatus());
        assertEquals(InspectionStatus.COLLECT_FAILED, item(capped, TOPIC_UNCLEAN_LEADER).getStatus());
        assertTrue(item(capped, TOPIC_RF_LT_MIN_ISR).getMetricValue().contains("超过检查上限 50"));
        assertTrue(item(capped, TOPIC_RF_LT_MIN_ISR).getMessage().contains("暂跳过配置级副本检查"));

        Map<String, Map<String, String>> configs = new LinkedHashMap<>();
        for (int i = 0; i < 4; i++) {
            configs.put("t" + i, Map.of("min.insync.replicas", "3",
                    "unclean.leader.election.enable", "true"));
        }
        List<InspectionItemResult> risky = plan(new InspectionObservation(CLUSTER, List.of("online"),
                healthySnapshot().toBuilder().topics(many.subList(0, 4)).topicConfigs(configs).build(),
                0, healthyMetrics(), healthyWindow(), defaults()));
        assertEquals(InspectionStatus.FAIL, item(risky, TOPIC_RF_LT_MIN_ISR).getStatus());
        assertEquals(InspectionStatus.FAIL, item(risky, TOPIC_UNCLEAN_LEADER).getStatus());
        assertTrue(item(risky, TOPIC_RF_LT_MIN_ISR).getMessage().endsWith(" 等"));
        assertEquals("4 个", item(risky, TOPIC_UNCLEAN_LEADER).getMetricValue());
    }

    @Test
    void catalogCodeConstantsCoverAll29DefaultsWithConsistentCategoriesAndUnits() throws Exception {
        List<DefaultItem> defaults = InspectionCatalog.defaults();
        assertEquals(29, defaults.size());

        Map<String, String> expectedCategory = Map.of(
                "CLUSTER_", InspectionCatalog.CAT_CLUSTER,
                "TOPIC_", InspectionCatalog.CAT_TOPIC,
                "GROUP_", InspectionCatalog.CAT_GROUP,
                "PERF_", InspectionCatalog.CAT_PERF);
        for (DefaultItem d : defaults) {
            assertSame(d, InspectionCatalog.defaultOf(d.code()), "defaultOf 应命中同一目录项: " + d.code());
            String cat = expectedCategory.entrySet().stream()
                    .filter(e -> d.code().startsWith(e.getKey())).findFirst().orElseThrow().getValue();
            assertEquals(cat, d.category(), "目录分类与编码前缀应一致: " + d.code());
            assertNotNull(d.name());
            assertNotNull(d.unit());
        }
        java.util.Set<String> catalogCodes = new java.util.HashSet<>();
        for (java.lang.reflect.Field f : InspectionCatalog.Code.class.getDeclaredFields()) {
            if (f.getType() == String.class) {
                String code = (String) f.get(null);
                catalogCodes.add(code);
                assertNotNull(InspectionCatalog.defaultOf(code), "Code 常量必须在目录中有定义: " + f.getName());
            }
        }
        assertEquals(defaults.stream().map(DefaultItem::code).collect(Collectors.toSet()), catalogCodes);
    }

    @Test
    void planKeepsAll29OutputsEquivalentToCatalogMetadataAndUnits() {
        List<InspectionItemResult> items = plan(observation());
        assertEquals(29, items.size());

        Map<String, String> expectedMetrics = Map.ofEntries(
                Map.entry(CLUSTER_BROKER_ONLINE, "2/2（100.0%）"),
                Map.entry(CLUSTER_CONTROLLER, "Broker-0 (broker-0)"),
                Map.entry(CLUSTER_ID, "cid-1"),
                Map.entry(CLUSTER_UNDER_REPLICATED, "0.0 个"),
                Map.entry(CLUSTER_OFFLINE_PARTITION, "0.0 个"),
                Map.entry(CLUSTER_ISR_RATIO, "100.0%（4/4）"),
                Map.entry(CLUSTER_DISK_USAGE, "50.0%"),
                Map.entry(CLUSTER_ACTIVE_ALERTS, "0.0 条"),
                Map.entry(CLUSTER_CONN_COUNT, "10.0 个"),
                Map.entry(CLUSTER_REASSIGNMENT_ACTIVE, "0.0 个"),
                Map.entry(TOPIC_SINGLE_REPLICA, "0.0 个"),
                Map.entry(TOPIC_RF_LT_MIN_ISR, "0 个"),
                Map.entry(TOPIC_INTERNAL_HEALTH, "0.0 个"),
                Map.entry(TOPIC_NO_TRAFFIC, "0.0 个"),
                Map.entry(TOPIC_PARTITION_BALANCE, "偏差 0.0%（最多 2 / 最少 2）"),
                Map.entry(TOPIC_UNCLEAN_LEADER, "0 个"),
                Map.entry(GROUP_TOTAL_LAG, "0 条"),
                Map.entry(GROUP_TOP_LAG, "100 条（g1）"),
                Map.entry(GROUP_REBALANCE_ACTIVE, "0.0 个"),
                Map.entry(GROUP_NO_CONSUMER_LAG, "0.0 个"),
                Map.entry(GROUP_CONSUME_SLOW, "100.0%（生产 100.0 / 消费 100.0 条/分）"),
                Map.entry(GROUP_REBALANCE_RECENT, "0.0 个"),
                Map.entry(PERF_REQUEST_LATENCY_AVG, "10.0ms"),
                Map.entry(PERF_REQUEST_LATENCY_MAX, "20.0ms"),
                Map.entry(PERF_NETWORK_IO, "20.0%"),
                Map.entry(PERF_PRODUCE_RATE, "下降 0.0%"),
                Map.entry(PERF_CONSUME_RATE, "下降 0.0%"),
                Map.entry(PERF_IO_WAIT, "10.0%"),
                Map.entry(InspectionCatalog.Code.PERF_CONN_RATE, "5.0 次/分"));
        assertEquals(expectedMetrics.keySet(), items.stream()
                .map(InspectionItemResult::getItemCode).collect(Collectors.toSet()));

        Map<String, InspectionItemConfigView> cfg = defaults();
        for (InspectionItemResult r : items) {
            DefaultItem d = InspectionCatalog.defaultOf(r.getItemCode());
            assertEquals(d.code(), r.getItemCode());
            assertEquals(d.category(), r.getCategory());
            assertEquals(d.categoryName(), r.getCategoryName());
            assertEquals(cfg.get(d.code()).getItemName(), r.getItemName());
            assertEquals(d.severity(), r.getSeverity());
            assertEquals(d.describe(d.unit()), r.getThreshold());
            assertEquals(InspectionStatus.PASS, r.getStatus());
            assertEquals(InspectionStatus.EMPTY_TEXT, r.getSuggestion());
            assertEquals(expectedMetrics.get(d.code()), r.getMetricValue(), "实测值/单位与目录应一致: " + d.code());
        }
    }
}
