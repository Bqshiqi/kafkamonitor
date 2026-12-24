package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.dto.ConsumerGroupInfo;
import cn.com.cintel.kafkamonitor.dto.TopicInfo;
import cn.com.cintel.kafkamonitor.service.admin.BatchPlanner.BatchPlan;
import cn.com.cintel.kafkamonitor.service.admin.BatchPlanner.DeletePlan;
import cn.com.cintel.kafkamonitor.service.admin.BatchPlanner.DeleteRow;
import cn.com.cintel.kafkamonitor.service.admin.BatchPlanner.IncreaseRow;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

/** 纯函数单测：不启动 Spring，不 mock Admin / DB，也不读时钟。 */
class BatchPlannerTest {

    @Test
    void toStringListNormalizesNullSingleMultiAndNonStringElements() {
        assertEquals(List.of(), BatchPlanner.toStringList(null));
        assertEquals(List.of(), BatchPlanner.toStringList("not-a-list"));
        assertEquals(List.of("a"), BatchPlanner.toStringList(List.of(" a ")));
        assertEquals(List.of("a", "b", "c"), BatchPlanner.toStringList(List.of("a", " b ", "c")));
        assertEquals(List.of("1", "2"), BatchPlanner.toStringList(
                Arrays.asList(1, "2", null, "", "  ", 1)));
    }

    @Test
    void isInternalTopicOnlyMatchesDoubleUnderscorePrefix() {
        assertTrue(BatchPlanner.isInternalTopic("__consumer_offsets"));
        assertTrue(BatchPlanner.isInternalTopic("__"));
        assertFalse(BatchPlanner.isInternalTopic("orders"));
        assertFalse(BatchPlanner.isInternalTopic("_orders"));
        assertFalse(BatchPlanner.isInternalTopic(null));
    }

    @Test
    void planDeleteTopicsSkipsInternalAndPreservesRowContract() {
        DeletePlan plan = BatchPlanner.planDeleteTopics(
                List.of("orders", "__consumer_offsets", "events"), BatchPlanner::isInternalTopic);

        assertEquals(3, plan.rows().size());
        DeleteRow write = plan.rows().get(0);
        assertEquals("orders", write.topic());
        assertTrue(write.write());
        assertEquals(List.of("topic", "success", "message"), new ArrayList<>(write.toMap(true, "已删除").keySet()));

        Map<String, Object> deleted = write.toMap(true, "已删除");
        assertEquals(Set.of("topic", "success", "message"), deleted.keySet());
        assertEquals("orders", deleted.get("topic"));
        assertEquals(true, deleted.get("success"));
        assertEquals("已删除", deleted.get("message"));

        DeleteRow internal = plan.rows().get(1);
        assertFalse(internal.write());
        Map<String, Object> skipped = internal.toMap(false, null);
        assertEquals("__consumer_offsets", skipped.get("topic"));
        assertEquals(false, skipped.get("success"));
        assertEquals("内部 Topic 不允许删除", skipped.get("message"));
        assertEquals(Set.of("topic", "success", "message"), skipped.keySet());

        DeleteRow other = plan.rows().get(2);
        assertTrue(other.write());
        assertEquals("删除失败", other.toMap(false, "删除失败").get("message"));
    }

    @Test
    void planDeleteTopicsThreeArgOverloadIgnoresExistingNamesForContract() {
        DeletePlan plan = BatchPlanner.planDeleteTopics(
                List.of("orders", "missing"), Set.of("orders"), BatchPlanner::isInternalTopic);
        assertTrue(plan.rows().get(0).write());
        assertTrue(plan.rows().get(1).write()); // 不存在也尝试写，失败由写异常决定
    }

    @Test
    void planIncreasePartitionsNormalizesMode() {
        List<TopicInfo> snapshot = List.of(topic("t", 3));
        assertEquals("SET", BatchPlanner.planIncreasePartitions(
                List.of("t"), " set ", 2, 8, snapshot, BatchPlanner::isInternalTopic).mode());
        assertEquals("INCREASE", BatchPlanner.planIncreasePartitions(
                List.of("t"), "weird", 2, 8, snapshot, BatchPlanner::isInternalTopic).mode());
        assertEquals("INCREASE", BatchPlanner.planIncreasePartitions(
                List.of("t"), null, 2, 8, snapshot, BatchPlanner::isInternalTopic).mode());
    }

    @Test
    void planIncreasePartitionsHandlesIncreaseSetShrinkMissingAndInternal() {
        List<TopicInfo> snapshot = List.of(topic("t", 3), topic("big", 10));
        List<String> topics = List.of("t", "big", "missing", "__consumer_offsets");

        // INCREASE：当前 3 + increaseBy 2 = 5
        BatchPlan increase = BatchPlanner.planIncreasePartitions(
                topics, "INCREASE", 2, 8, snapshot, BatchPlanner::isInternalTopic);
        assertEquals("INCREASE", increase.mode());
        List<IncreaseRow> rows = increase.rows();
        assertEquals(4, rows.size());

        IncreaseRow normal = rows.get(0);
        assertTrue(normal.write());
        assertEquals(5, normal.newCount());
        Map<String, Object> ok = normal.toMap(true, "3 → 5");
        assertEquals(List.of("topic", "fromPartitions", "success", "toPartitions", "message"),
                new ArrayList<>(ok.keySet()));
        assertEquals("t", ok.get("topic"));
        assertEquals(3, ok.get("fromPartitions"));
        assertEquals(true, ok.get("success"));
        assertEquals(5, ok.get("toPartitions"));
        assertEquals("3 → 5", ok.get("message"));

        Map<String, Object> failedWrite = normal.toMap(false, "boom");
        assertEquals(false, failedWrite.get("success"));
        assertEquals("boom", failedWrite.get("message"));

        // missing：不写、不计 skipped
        IncreaseRow missing = rows.get(2);
        assertFalse(missing.write());
        assertFalse(missing.skipped());
        Map<String, Object> missingRow = missing.toMap(null, null);
        assertEquals(Set.of("topic", "success", "message"), missingRow.keySet());
        assertEquals(false, missingRow.get("success"));
        assertEquals("Topic 不存在", missingRow.get("message"));

        // internal：写跳过
        IncreaseRow internal = rows.get(3);
        assertFalse(internal.write());
        assertTrue(internal.skipped());
        Map<String, Object> internalRow = internal.toMap(null, null);
        assertEquals(false, internalRow.get("success"));
        assertEquals(true, internalRow.get("skipped"));
        assertEquals("内部 Topic 不支持扩分区", internalRow.get("message"));

        // SET 模式：big 当前 10 > 目标 8，缩容跳过；t 当前 3 → 8
        BatchPlan set = BatchPlanner.planIncreasePartitions(
                topics, "SET", 2, 8, snapshot, BatchPlanner::isInternalTopic);
        assertEquals("SET", set.mode());
        IncreaseRow setOk = set.rows().get(0);
        assertTrue(setOk.write());
        assertEquals(8, setOk.newCount());

        IncreaseRow shrink = set.rows().get(1);
        assertFalse(shrink.write());
        assertTrue(shrink.skipped());
        Map<String, Object> shrinkRow = shrink.toMap(null, null);
        assertEquals(List.of("topic", "fromPartitions", "success", "skipped", "toPartitions", "message"),
                new ArrayList<>(shrinkRow.keySet()));
        assertEquals("big", shrinkRow.get("topic"));
        assertEquals(10, shrinkRow.get("fromPartitions"));
        assertEquals(false, shrinkRow.get("success"));
        assertEquals(true, shrinkRow.get("skipped"));
        assertEquals(10, shrinkRow.get("toPartitions"));
        assertEquals("当前已有 10 个分区，不满足扩分区条件", shrinkRow.get("message"));
    }

    @Test
    void toCsvHandlesHeaderEscapingAndEmptyList() {
        assertEquals("无数据\r\n", BatchPlanner.toCsv(List.of()));

        Map<String, Object> row1 = new LinkedHashMap<>();
        row1.put("a", "x,y");
        row1.put("b", "say \"hi\"");
        row1.put("c", "line1\nline2");
        row1.put("d", null);
        Map<String, Object> row2 = new LinkedHashMap<>();
        row2.put("a", "plain");
        row2.put("b", 7);
        row2.put("c", "z");
        row2.put("d", "");

        assertEquals("a,b,c,d\r\n\"x,y\",\"say \"\"hi\"\"\",\"line1\nline2\",\r\nplain,7,z,\r\n",
                BatchPlanner.toCsv(List.of(row1, row2)));
        assertEquals("\"a,b\"", BatchPlanner.escapeCsv("a,b"));
        assertEquals("plain", BatchPlanner.escapeCsv("plain"));
    }

    @Test
    void exportProjectionsPreserveFieldOrderAndAggregates() {
        ConsumerGroupInfo group = ConsumerGroupInfo.builder()
                .groupId("g1").state("Stable").protocol("range").groupType("CLASSIC")
                .members(List.of(ConsumerGroupInfo.MemberInfo.builder().memberId("m1").build()))
                .offsets(List.of(
                        ConsumerGroupInfo.TopicOffsetInfo.builder()
                                .topic("t1").partition(0).currentOffset(8).logEndOffset(10).lag(2).build(),
                        ConsumerGroupInfo.TopicOffsetInfo.builder()
                                .topic("t1").partition(1).currentOffset(5).logEndOffset(10).lag(5).build()))
                .build();
        Map<String, Object> groupRow = BatchPlanner.projectConsumerGroup(group);
        assertEquals(List.of("groupId", "state", "protocol", "groupType", "memberCount", "topicCount",
                        "partitionCount", "totalLag", "totalMessages", "totalCommitted"),
                new ArrayList<>(groupRow.keySet()));
        assertEquals(1, groupRow.get("memberCount"));
        assertEquals(1L, groupRow.get("topicCount"));
        assertEquals(2, groupRow.get("partitionCount"));
        assertEquals(7L, groupRow.get("totalLag"));
        assertEquals(20L, groupRow.get("totalMessages"));
        assertEquals(13L, groupRow.get("totalCommitted"));

        TopicInfo topic = TopicInfo.builder().name("t1").internal(true)
                .partitions(List.of(
                        TopicInfo.PartitionInfo.builder().size(100).earliestOffset(0).latestOffset(10).build(),
                        TopicInfo.PartitionInfo.builder().size(50).earliestOffset(5).latestOffset(15).build()))
                .build();
        Map<String, Object> topicRow = BatchPlanner.projectTopic(topic);
        assertEquals(List.of("name", "internal", "partitionCount", "totalSize", "totalMessages"),
                new ArrayList<>(topicRow.keySet()));
        assertEquals("t1", topicRow.get("name"));
        assertEquals(true, topicRow.get("internal"));
        assertEquals(2, topicRow.get("partitionCount"));
        assertEquals(150L, topicRow.get("totalSize"));
        assertEquals(20L, topicRow.get("totalMessages"));
    }

    @Test
    void projectTopicClampsNegativePartitionMessageCountToZero() {
        TopicInfo topic = TopicInfo.builder().name("t-inverted").internal(false)
                .partitions(List.of(
                        TopicInfo.PartitionInfo.builder().size(10).earliestOffset(20).latestOffset(10).build(),
                        TopicInfo.PartitionInfo.builder().size(30).earliestOffset(5).latestOffset(13).build()))
                .build();
        Map<String, Object> row = BatchPlanner.projectTopic(topic);
        assertEquals(40L, row.get("totalSize"));
        assertEquals(8L, row.get("totalMessages"));
    }

    private static TopicInfo topic(String name, int partitionCount) {
        List<TopicInfo.PartitionInfo> partitions = new ArrayList<>();
        for (int i = 0; i < partitionCount; i++) {
            partitions.add(TopicInfo.PartitionInfo.builder().partition(i).build());
        }
        return TopicInfo.builder().name(name).partitions(partitions).build();
    }
}
