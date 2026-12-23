package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.dto.ConsumerGroupInfo;
import cn.com.cintel.kafkamonitor.dto.ConsumerGroupSummary;
import cn.com.cintel.kafkamonitor.dto.TopicInfo;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：投影口径、null 防护与 TopologyAssembler 双 lag 语义，不依赖 Spring / Kafka / DB。 */
class ConsumerGroupSummaryTest {

    private static ConsumerGroupInfo.TopicOffsetInfo off(String topic, int partition,
                                                         long logEnd, long current, long lag) {
        return ConsumerGroupInfo.TopicOffsetInfo.builder()
                .topic(topic).partition(partition).logEndOffset(logEnd).currentOffset(current).lag(lag).build();
    }

    private static ConsumerGroupInfo.MemberInfo member(List<String> assignments) {
        return ConsumerGroupInfo.MemberInfo.builder().memberId("m").assignments(assignments).build();
    }

    @Test
    void fromProjectsTypedAggregates() {
        ConsumerGroupInfo g = ConsumerGroupInfo.builder()
                .groupId("g1").state("Stable")
                .members(List.of(member(List.of("t1-0", "t1-1")), member(null)))
                .offsets(List.of(
                        off("t1", 0, 10, 8, 2),
                        off("t1", 1, 10, 5, 5),
                        off("t2", 0, 20, 10, 10)))
                .build();
        ConsumerGroupSummary s = ConsumerGroupSummary.from(g);
        assertEquals(17L, s.totalLag());
        assertEquals(2, s.memberCount());
        assertEquals(2, s.topicCount());
        assertEquals(3, s.partitionCount());
        assertEquals(40L, s.totalMessages());
        assertEquals(23L, s.totalCommitted());
        assertEquals(2, s.assignmentCount());
    }

    @Test
    void fromGuardsNullGroupOffsetsMembersAndNullTopics() {
        ConsumerGroupSummary empty = ConsumerGroupSummary.from(null);
        assertEquals(0L, empty.totalLag());
        assertEquals(0, empty.memberCount());
        assertEquals(0, empty.topicCount());

        ConsumerGroupSummary nullLists = ConsumerGroupSummary.from(
                ConsumerGroupInfo.builder().groupId("g").offsets(null).members(null).build());
        assertEquals(0L, nullLists.totalLag());
        assertEquals(0, nullLists.memberCount());
        assertEquals(0, nullLists.topicCount());

        ConsumerGroupSummary withNulls = ConsumerGroupSummary.from(ConsumerGroupInfo.builder()
                .groupId("g")
                .offsets(Arrays.asList(off("t1", 0, 10, 5, 5), null, off(null, 1, 4, 4, 0)))
                .members(Arrays.asList(member(List.of("a")), null))
                .build());
        assertEquals(5L, withNulls.totalLag());
        assertEquals(2, withNulls.memberCount());
        assertEquals(2, withNulls.topicCount()); // null topic 保留原 distinct 口径计 1
        assertEquals(2, withNulls.partitionCount());
        assertEquals(1, withNulls.assignmentCount());
    }

    @Test
    void batchPlannerProjectionUsesSummaryAndSurvivesNullOffsets() {
        ConsumerGroupInfo g = ConsumerGroupInfo.builder().groupId("g1").offsets(null).build();
        Map<String, Object> row = BatchPlanner.projectConsumerGroup(g);
        assertEquals(0L, row.get("totalLag"));
        assertEquals(0L, row.get("topicCount"));
        assertEquals(0, row.get("memberCount"));
        assertEquals(0, row.get("partitionCount"));
        assertEquals(List.of("groupId", "state", "protocol", "groupType", "memberCount", "topicCount",
                "partitionCount", "totalLag", "totalMessages", "totalCommitted"),
                new java.util.ArrayList<>(row.keySet()));
    }

    @Test
    @SuppressWarnings("unchecked")
    void topologyAssemblerKeepsDualLagSemantics() {
        TopicInfo noParts = TopicInfo.builder().name("known").partitions(null).build();
        ConsumerGroupInfo g = ConsumerGroupInfo.builder()
                .groupId("g1").state("Stable").members(List.of(member(List.of("known-0"))))
                .offsets(List.of(off("known", 0, 10, 5, 5), off("ghost", 0, 10, 5, 5)))
                .build();

        TopologyAssembler assembler = new TopologyAssembler();
        Map<String, Object> topology = assembler.toTopology(List.of(noParts), List.of(g));
        Map<String, Object> overview = assembler.toTopicsOverview(List.of(noParts), List.of(g));

        // 拓扑按 group 的 groupLag 累加（含未匹配 Topic 的 ghost 连线）= 10；
        // 概览按 link 累加（仅匹配 known）= 5；双 lag 语义保留，不合并
        assertEquals(10L, ((Map<String, Object>) topology.get("stats")).get("totalLag"));
        assertEquals(5L, ((Map<String, Object>) overview.get("stats")).get("totalLag"));
        Map<String, Object> groupNode = ((List<Map<String, Object>>) topology.get("groups")).get(0);
        assertEquals(10L, groupNode.get("lag"));
        assertEquals(2, groupNode.get("topicCount"));
        assertEquals(1, groupNode.get("memberCount"));
    }
}
