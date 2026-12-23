package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.dto.ConsumerGroupInfo;
import cn.com.cintel.kafkamonitor.dto.TopicInfo;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** 纯数据单测：不依赖 Admin mock，也不启动 Spring Context。 */
class TopologyAssemblerTest {

    private final TopologyAssembler assembler = new TopologyAssembler();

    private static TopicInfo.PartitionInfo part(int p, int leader, List<Integer> replicas, long earliest, long latest) {
        return TopicInfo.PartitionInfo.builder()
                .partition(p).leader(leader).replicas(replicas).isr(replicas)
                .earliestOffset(earliest).latestOffset(latest).build();
    }

    private static TopicInfo topic(String name, boolean internal, TopicInfo.PartitionInfo... parts) {
        return TopicInfo.builder().name(name).internal(internal).partitions(Arrays.asList(parts)).build();
    }

    private static ConsumerGroupInfo.TopicOffsetInfo off(String topic, int partition,
                                                         long logEnd, long current, long lag) {
        return ConsumerGroupInfo.TopicOffsetInfo.builder()
                .topic(topic).partition(partition).logEndOffset(logEnd).currentOffset(current).lag(lag).build();
    }

    private static List<ConsumerGroupInfo.MemberInfo> members(int n) {
        List<ConsumerGroupInfo.MemberInfo> list = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            list.add(ConsumerGroupInfo.MemberInfo.builder().memberId("m" + i).build());
        }
        return list;
    }

    private static List<TopicInfo> sampleTopics() {
        return Arrays.asList(
                topic("orders", false,
                        part(0, 1, Arrays.asList(1, 2), 0, 100),
                        part(1, 2, Arrays.asList(2, 3), 0, 200)),
                topic("__internal", true,
                        part(0, 1, Collections.singletonList(1), 0, 50)));
    }

    private static List<ConsumerGroupInfo> sampleGroups() {
        // g1 的 orders 分区故意按 1、0 逆序给出，用于验证排序
        ConsumerGroupInfo g1 = ConsumerGroupInfo.builder()
                .groupId("g1").state("Stable").protocol("range").members(members(2))
                .offsets(Arrays.asList(
                        off("orders", 1, 200, 150, 50),
                        off("orders", 0, 100, 80, 20),
                        off("__internal", 0, 50, 10, 40)))
                .build();
        ConsumerGroupInfo g2 = ConsumerGroupInfo.builder()
                .groupId("g2").state("Empty").protocol("range").members(null)
                .offsets(Collections.singletonList(off("orders", 0, 100, 100, 0)))
                .build();
        return Arrays.asList(g1, g2);
    }

    @SuppressWarnings("unchecked")
    private static <T> T cast(Object o) {
        return (T) o;
    }

    private static Map<String, Object> map(Object o) {
        return cast(o);
    }

    private static List<Map<String, Object>> maps(Object o) {
        return cast(o);
    }

    @Test
    void toTopology_returnsFourKeysAndCorrectNodesLinksStats() {
        Map<String, Object> result = assembler.toTopology(sampleTopics(), sampleGroups());

        assertEquals(4, result.size());
        assertTrue(result.keySet().containsAll(Arrays.asList("topics", "groups", "links", "stats")));

        List<Map<String, Object>> topics = cast(result.get("topics"));
        assertEquals(2, topics.size());
        Map<String, Object> ordersNode = topics.get(0);
        assertEquals("orders", ordersNode.get("name"));
        assertEquals(false, ordersNode.get("internal"));
        assertEquals(2, ordersNode.get("partitionCount"));
        assertEquals(300L, ordersNode.get("totalOffset"));

        List<Map<String, Object>> groups = cast(result.get("groups"));
        assertEquals(2, groups.size());
        Map<String, Object> g1 = groups.get(0);
        assertEquals("g1", g1.get("groupId"));
        assertEquals("Stable", g1.get("state"));
        assertEquals("range", g1.get("protocol"));
        assertEquals(2, g1.get("memberCount"));
        assertEquals(2, g1.get("topicCount"));
        assertEquals(3, g1.get("partitionCount"));
        assertEquals(350L, g1.get("totalOffset"));
        assertEquals(240L, g1.get("committedOffset"));
        assertEquals(110L, g1.get("lag"));

        List<Map<String, Object>> g1Topics = cast(g1.get("topics"));
        Map<String, Object> ordersDetail = g1Topics.get(0);
        assertEquals("orders", ordersDetail.get("topic"));
        assertEquals(Arrays.asList(0, 1), ordersDetail.get("partitions")); // 排序
        assertEquals(70L, ordersDetail.get("lag"));

        List<Map<String, Object>> links = cast(result.get("links"));
        assertEquals(3, links.size());
        Map<String, Object> link = links.get(0);
        assertEquals("orders", link.get("topic"));
        assertEquals("g1", link.get("group"));
        assertEquals(Arrays.asList(0, 1), link.get("partitions")); // 排序
        assertEquals(2, link.get("partitionCount"));
        assertEquals(300L, link.get("totalOffset"));
        assertEquals(230L, link.get("committedOffset"));
        assertEquals(70L, link.get("lag"));

        Map<String, Object> stats = cast(result.get("stats"));
        assertEquals(2, stats.get("topicCount"));
        assertEquals(2, stats.get("groupCount"));
        assertEquals(3, stats.get("linkCount"));
        assertEquals(110L, stats.get("totalLag")); // 按 group 累加：110 + 0
    }

    @Test
    void toTopicsOverview_returnsTwoKeysAndPerTopicOwnerAggregates() {
        Map<String, Object> result = assembler.toTopicsOverview(sampleTopics(), sampleGroups());

        assertEquals(2, result.size());
        assertTrue(result.keySet().containsAll(Arrays.asList("topics", "stats")));

        List<Map<String, Object>> topics = cast(result.get("topics"));
        assertEquals(2, topics.size());
        Map<String, Object> ordersNode = topics.get(0);
        assertEquals("orders", ordersNode.get("name"));
        assertEquals(2, ordersNode.get("partitionCount"));
        assertEquals(2, ordersNode.get("replicationFactor"));
        assertEquals(300L, ordersNode.get("totalMessages"));

        List<Map<String, Object>> parts = cast(ordersNode.get("partitions"));
        assertEquals(2, parts.size());
        assertEquals(0, parts.get(0).get("partition"));
        assertEquals(1, parts.get(0).get("leader"));
        assertEquals(Arrays.asList(1, 2), parts.get(0).get("replicas"));
        assertEquals(Arrays.asList(1, 2), parts.get(0).get("isr"));
        assertEquals(0L, parts.get(0).get("earliestOffset"));
        assertEquals(100L, parts.get(0).get("latestOffset"));

        assertEquals(2, ordersNode.get("consumerGroupCount"));
        assertEquals(70L, ordersNode.get("totalLag"));
        List<Map<String, Object>> consumers = cast(ordersNode.get("consumers"));
        assertEquals(2, consumers.size());
        Map<String, Object> c = consumers.get(0);
        assertEquals("g1", c.get("groupId"));
        assertEquals("Stable", c.get("state"));
        assertEquals(2, c.get("memberCount"));
        assertEquals(2, c.get("partitionCount"));
        assertEquals(Arrays.asList(0, 1), c.get("partitions")); // 排序
        assertEquals(300L, c.get("totalOffset"));
        assertEquals(230L, c.get("committedOffset"));
        assertEquals(70L, c.get("lag"));

        Map<String, Object> internalNode = topics.get(1);
        assertEquals(1, internalNode.get("consumerGroupCount"));
        assertEquals(40L, internalNode.get("totalLag"));

        Map<String, Object> stats = cast(result.get("stats"));
        assertEquals(2, stats.get("topicCount"));
        assertEquals(2, stats.get("subscribedCount"));
        assertEquals(0, stats.get("unsubscribedCount"));
        assertEquals(2, stats.get("groupCount"));
        assertEquals(3, stats.get("linkCount"));
        assertEquals(110L, stats.get("totalLag")); // 按 link 累加：70 + 40 + 0
    }

    @Test
    void bothViews_agreeOnTotalLag() {
        Map<String, Object> topologyStats = cast(assembler.toTopology(sampleTopics(), sampleGroups()).get("stats"));
        Map<String, Object> overviewStats = cast(assembler.toTopicsOverview(sampleTopics(), sampleGroups()).get("stats"));

        assertEquals(topologyStats.get("totalLag"), overviewStats.get("totalLag"));
        assertEquals(110L, topologyStats.get("totalLag"));
    }

    @Test
    void nullAndMissingData_areSkippedWithoutThrowing() {
        TopicInfo noParts = TopicInfo.builder().name("noParts").partitions(null).build();
        TopicInfo nullRep = TopicInfo.builder().name("nullRep")
                .partitions(Collections.singletonList(
                        TopicInfo.PartitionInfo.builder().partition(0).replicas(null).build()))
                .build();
        List<TopicInfo> topics = Arrays.asList(noParts, nullRep);

        ConsumerGroupInfo noOffsets = ConsumerGroupInfo.builder().groupId("noOffsets").offsets(null).build();
        ConsumerGroupInfo nullEntry = ConsumerGroupInfo.builder().groupId("nullEntry")
                .offsets(Arrays.asList(off("noParts", 0, 10, 5, 5), null)).build();
        ConsumerGroupInfo ghost = ConsumerGroupInfo.builder().groupId("ghost")
                .offsets(Collections.singletonList(off("ghost", 0, 10, 5, 5))).build();
        List<ConsumerGroupInfo> groups = Arrays.asList(noOffsets, nullEntry, ghost);

        assertDoesNotThrow(() -> {
            Map<String, Object> topology = assembler.toTopology(topics, groups);
            Map<String, Object> overview = assembler.toTopicsOverview(topics, groups);
            assertEquals(4, topology.size());
            assertEquals(2, overview.size());

            // 概览跳过 null offsets 组、null 条目与未知 Topic，只保留 noParts 一条连线
            Map<String, Object> overviewStats = cast(overview.get("stats"));
            assertEquals(3, overviewStats.get("groupCount"));
            assertEquals(1, overviewStats.get("linkCount"));

            // 拓扑仍为每条连线生成 link（含未知 Topic），但同样不抛异常
            Map<String, Object> topoStats = cast(topology.get("stats"));
            assertEquals(2, topoStats.get("linkCount"));
        });

        assertDoesNotThrow(() -> {
            assertEquals(4, assembler.toTopology(null, null).size());
            assertEquals(2, assembler.toTopicsOverview(null, null).size());
        });
    }

    @Test
    void typedIntermediateRecords_produceEquivalentMapViews() {
        TopologyAssembler.TopicLink link = new TopologyAssembler.TopicLink(
                "orders", Arrays.asList(0, 1), 300L, 230L, 70L);
        Map<String, Object> detail = link.toDetailMap();
        assertEquals(Arrays.asList("topic", "partitions", "partitionCount", "totalOffset", "committedOffset", "lag"),
                new ArrayList<>(detail.keySet()));
        assertEquals(Arrays.asList("topic", "group", "partitions", "partitionCount",
                        "totalOffset", "committedOffset", "lag"),
                new ArrayList<>(link.toLinkMap("g1").keySet()));
        assertEquals("g1", link.toLinkMap("g1").get("group"));
        assertEquals(70L, detail.get("lag"));

        TopologyAssembler.TopicOverviewNode node = new TopologyAssembler.TopicOverviewNode(
                "orders", false, 2, 2, 300L, Collections.emptyList(),
                new ArrayList<>(List.of(new TopologyAssembler.TopicConsumer("g1", "Stable", 2, link))));
        assertEquals(70L, node.totalLag());
        assertTrue(node.subscribed());
        Map<String, Object> nodeMap = node.toDetailMap();
        assertEquals(Arrays.asList("name", "internal", "partitionCount", "replicationFactor",
                        "totalMessages", "partitions", "consumerGroupCount", "totalLag", "consumers"),
                new ArrayList<>(nodeMap.keySet()));
        assertEquals(1, nodeMap.get("consumerGroupCount"));
        assertEquals(70L, nodeMap.get("totalLag"));
        Map<String, Object> consumer = maps(nodeMap.get("consumers")).get(0);
        assertEquals(Arrays.asList("groupId", "state", "memberCount", "partitionCount",
                        "partitions", "totalOffset", "committedOffset", "lag"),
                new ArrayList<>(consumer.keySet()));
        assertEquals(70L, consumer.get("lag"));
        assertEquals(230L, consumer.get("committedOffset"));
    }

    @Test
    void outputMapKeyOrder_isPreservedAcrossBothViews() {
        Map<String, Object> topo = assembler.toTopology(sampleTopics(), sampleGroups());
        // 顶层结果沿用原 HashMap 契约，仅断言键集合；内部 LinkedHashMap 断言精确键序
        assertEquals(4, topo.size());
        assertTrue(topo.keySet().containsAll(Arrays.asList("topics", "groups", "links", "stats")));
        Map<String, Object> topicNode = maps(topo.get("topics")).get(0);
        assertEquals(Arrays.asList("name", "internal", "partitionCount", "totalOffset"),
                new ArrayList<>(topicNode.keySet()));
        Map<String, Object> groupNode = maps(topo.get("groups")).get(0);
        assertEquals(Arrays.asList("groupId", "state", "protocol", "memberCount", "topicCount",
                        "partitionCount", "totalOffset", "committedOffset", "lag", "topics"),
                new ArrayList<>(groupNode.keySet()));
        Map<String, Object> groupTopic = maps(groupNode.get("topics")).get(0);
        assertEquals(Arrays.asList("topic", "partitions", "partitionCount", "totalOffset", "committedOffset", "lag"),
                new ArrayList<>(groupTopic.keySet()));
        Map<String, Object> link = maps(topo.get("links")).get(0);
        assertEquals(Arrays.asList("topic", "group", "partitions", "partitionCount",
                        "totalOffset", "committedOffset", "lag"),
                new ArrayList<>(link.keySet()));
        assertEquals(Arrays.asList("topicCount", "groupCount", "linkCount", "totalLag"),
                new ArrayList<>(map(topo.get("stats")).keySet()));

        Map<String, Object> overview = assembler.toTopicsOverview(sampleTopics(), sampleGroups());
        assertEquals(2, overview.size());
        assertTrue(overview.keySet().containsAll(Arrays.asList("topics", "stats")));
        assertEquals(Arrays.asList("name", "internal", "partitionCount", "replicationFactor",
                        "totalMessages", "partitions", "consumerGroupCount", "totalLag", "consumers"),
                new ArrayList<>(maps(overview.get("topics")).get(0).keySet()));
        assertEquals(Arrays.asList("topicCount", "subscribedCount", "unsubscribedCount",
                        "groupCount", "linkCount", "totalLag"),
                new ArrayList<>(map(overview.get("stats")).keySet()));
    }

    @Test
    void dualTotalLagSemantics_remainDistinctForUnmatchedTopics() {
        List<TopicInfo> topics = Collections.singletonList(
                topic("orders", false, part(0, 1, Collections.singletonList(1), 0, 100)));
        ConsumerGroupInfo g = ConsumerGroupInfo.builder()
                .groupId("g").state("Stable").members(members(1))
                .offsets(Arrays.asList(
                        off("orders", 0, 100, 93, 7),
                        off("ghost", 0, 50, 45, 5)))
                .build();

        Map<String, Object> topoStats = map(assembler.toTopology(topics, List.of(g)).get("stats"));
        Map<String, Object> overviewStats = map(assembler.toTopicsOverview(topics, List.of(g)).get("stats"));
        // 拓扑按 group 汇总：含未匹配 Topic 的连线 (7 + 5)
        assertEquals(12L, topoStats.get("totalLag"));
        // 概览按匹配 link 累加：只计 orders (7)
        assertEquals(7L, overviewStats.get("totalLag"));
        Map<String, Object> ordersNode = maps(assembler.toTopicsOverview(topics, List.of(g)).get("topics")).get(0);
        assertEquals(7L, ordersNode.get("totalLag"));
    }
}
