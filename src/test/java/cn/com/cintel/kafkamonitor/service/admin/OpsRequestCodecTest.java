package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.service.admin.OpsRequestCodec.CreateTopicRequest;
import cn.com.cintel.kafkamonitor.service.admin.OpsRequestCodec.ElectLeadersRequest;
import cn.com.cintel.kafkamonitor.service.admin.OpsRequestCodec.ReassignPartitionsRequest;
import cn.com.cintel.kafkamonitor.service.admin.OpsRequestCodec.ResetOffsetsRequest;
import cn.com.cintel.kafkamonitor.service.admin.OpsRequestCodec.TruncateRecordsRequest;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：仅覆盖 typed 解码、弱转与校验，不启动 Spring / Kafka / DB。 */
class OpsRequestCodecTest {

    @Test
    void decodeCreateTopicAppliesDefaultsAndWeakConversions() {
        CreateTopicRequest defaults = OpsRequestCodec.decodeCreateTopic(Map.of("name", "orders"));
        assertEquals("orders", defaults.name());
        assertEquals(1, defaults.partitions());
        assertEquals((short) 1, defaults.replicationFactor());
        assertTrue(defaults.configs().isEmpty());

        CreateTopicRequest full = OpsRequestCodec.decodeCreateTopic(Map.of(
                "name", 42, "partitions", "6", "replicationFactor", "3",
                "configs", Map.of("retention.ms", 86400000)));
        assertEquals("42", full.name());
        assertEquals(6, full.partitions());
        assertEquals((short) 3, full.replicationFactor());
        assertEquals("86400000", full.configs().get("retention.ms"));

        assertTrue(OpsRequestCodec.decodeCreateTopic(null).configs().isEmpty());
    }

    @Test
    void decodeUpdateTopicsConfigAndConsumeRequests() {
        OpsRequestCodec.UpdateTopicsConfigRequest cfg =
                OpsRequestCodec.decodeUpdateTopicsConfig(Map.of("topics", List.of("a", "b"),
                        "configs", Map.of("cleanup.policy", "compact")));
        assertEquals(List.of("a", "b"), cfg.topics());
        assertEquals("compact", cfg.configs().get("cleanup.policy"));

        OpsRequestCodec.ConsumeRequest consume = OpsRequestCodec.decodeConsume(
                Map.of("topic", "t", "maxMessages", "20", "timeoutMs", 1500L), "temp-1");
        assertEquals("t", consume.topic());
        assertEquals("temp-1", consume.groupId());
        assertEquals(20, consume.maxMessages());
        assertEquals(1500L, consume.timeoutMs());
        assertEquals("g1", OpsRequestCodec.decodeConsume(
                Map.of("groupId", "g1"), "temp-1").groupId());
        Map<String, Object> nullGroup = new HashMap<>();
        nullGroup.put("groupId", null);
        assertNull(OpsRequestCodec.decodeConsume(nullGroup, "temp-1").groupId());
        assertEquals(100, OpsRequestCodec.decodeConsume(null, "temp-1").maxMessages());

        OpsRequestCodec.ConsumeFromOffsetRequest from = OpsRequestCodec.decodeConsumeFromOffset(
                Map.of("topic", "t", "partition", "2", "offset", "100"));
        assertEquals("t", from.topic());
        assertEquals(2, from.partition());
        assertEquals(100L, from.offset());
        assertEquals(100, from.maxMessages());
        assertEquals(5000L, from.timeoutMs());
        assertThrows(IllegalArgumentException.class, () -> OpsRequestCodec.decodeConsumeFromOffset(Map.of("topic", "t")));
        assertThrows(IllegalArgumentException.class,
                () -> OpsRequestCodec.decodeConsumeFromOffset(Map.of("topic", "t", "partition", 0, "offset", "bad")));
    }

    @Test
    void decodeResetOffsetsCoversModesTopicsAndValidation() {
        ResetOffsetsRequest def = OpsRequestCodec.decodeResetOffsets(null);
        assertEquals("LATEST", def.mode());
        assertNull(def.offset());
        assertEquals(List.of(), def.topics());

        ResetOffsetsRequest earliest = OpsRequestCodec.decodeResetOffsets(
                Map.of("mode", " earliest ", "topics", Arrays.asList("t1", " ", null, "t2")));
        assertEquals("EARLIEST", earliest.mode());
        assertEquals(List.of("t1", "t2"), earliest.topics());

        ResetOffsetsRequest offset = OpsRequestCodec.decodeResetOffsets(Map.of("mode", "offset", "offset", "12"));
        assertEquals("OFFSET", offset.mode());
        assertEquals(12L, offset.offset());

        ResetOffsetsRequest ts = OpsRequestCodec.decodeResetOffsets(Map.of("mode", "TIMESTAMP", "timestamp", 1726500000000L));
        assertEquals("TIMESTAMP", ts.mode());
        assertEquals(1726500000000L, ts.timestamp());

        assertEquals("「指定 offset」方式必须提供 offset",
                assertThrows(IllegalArgumentException.class,
                        () -> OpsRequestCodec.decodeResetOffsets(Map.of("mode", "OFFSET"))).getMessage());
        assertEquals("「按时间」方式必须提供 timestamp（毫秒时间戳）",
                assertThrows(IllegalArgumentException.class,
                        () -> OpsRequestCodec.decodeResetOffsets(Map.of("mode", "TIMESTAMP"))).getMessage());
    }

    @Test
    void decodeTruncateRecordsCoversThreeWaysAndValidation() {
        TruncateRecordsRequest byN = OpsRequestCodec.decodeTruncateRecords(Map.of("keepLastN", "5"));
        assertEquals("OFFSET", byN.mode()); // 既有契约：KEEP_LAST_N 由 OpsPlanner.buildTruncatePlan 产出
        assertEquals(5L, byN.keepLastN());

        TruncateRecordsRequest byTs = OpsRequestCodec.decodeTruncateRecords(
                Map.of("mode", "timestamp", "timestamp", "1700000000000"));
        assertEquals("TIMESTAMP", byTs.mode());
        assertEquals(1700000000000L, byTs.timestamp());

        TruncateRecordsRequest byOffset = OpsRequestCodec.decodeTruncateRecords(Map.of(
                "partitions", List.of(
                        Map.of("partition", "0", "offset", 100),
                        Map.of("partition", 1, "offset", "bad"),
                        "ignored")));
        assertEquals("OFFSET", byOffset.mode());
        assertEquals(Map.of(0, 100L), byOffset.partitions());

        assertEquals("「保留最近 N 条」中的 N 必须大于 0",
                assertThrows(IllegalArgumentException.class,
                        () -> OpsRequestCodec.decodeTruncateRecords(Map.of("keepLastN", 0))).getMessage());
        assertEquals("按时间截断必须提供 timestamp（毫秒时间戳）",
                assertThrows(IllegalArgumentException.class,
                        () -> OpsRequestCodec.decodeTruncateRecords(Map.of("mode", "TIMESTAMP"))).getMessage());
    }

    @Test
    void decodeReassignPartitionsCoversBalanceAndManual() {
        ReassignPartitionsRequest balance = OpsRequestCodec.decodeReassignPartitions(
                Map.of("mode", " balance ", "topics", "t1"));
        assertEquals("BALANCE", balance.mode());
        assertEquals(List.of("t1"), balance.topics());
        assertTrue(balance.assignments().isEmpty());

        ReassignPartitionsRequest manual = OpsRequestCodec.decodeReassignPartitions(Map.of(
                "mode", "manual",
                "assignments", Map.of("t1", List.of(
                        Map.of("partition", "0", "replicas", List.of("1", 2)),
                        Map.of("partition", 1, "replicas", List.of()),
                        "ignored"),
                        "t2", "not-a-list")));
        assertEquals("MANUAL", manual.mode());
        assertEquals(1, manual.assignments().get("t1").size());
        assertEquals(0, manual.assignments().get("t1").get(0).partition());
        assertEquals(List.of(1, 2), manual.assignments().get("t1").get(0).replicas());
        assertFalse(manual.assignments().containsKey("t2"));
    }

    @Test
    void decodeElectLeadersRequiresPartitionsForUnclean() {
        ElectLeadersRequest preferred = OpsRequestCodec.decodeElectLeaders(null);
        assertEquals("PREFERRED", preferred.electionType());
        assertTrue(preferred.partitions().isEmpty());

        ElectLeadersRequest unclean = OpsRequestCodec.decodeElectLeaders(Map.of(
                "electionType", " unclean ",
                "partitions", List.of(
                        Map.of("topic", "t1", "partition", "0"),
                        Map.of("topic", "t1", "partition", 0),
                        Map.of("topic", 7, "partition", 1),
                        Map.of("partition", 2),
                        "ignored")));
        assertEquals("UNCLEAN", unclean.electionType());
        assertEquals(2, unclean.partitions().size());
        assertTrue(unclean.partitions().contains(new OpsRequestCodec.PartitionRef("t1", 0)));
        assertTrue(unclean.partitions().contains(new OpsRequestCodec.PartitionRef("7", 1)));

        assertEquals("强制选举（UNCLEAN）必须明确指定分区，该操作可能造成数据丢失",
                assertThrows(IllegalArgumentException.class,
                        () -> OpsRequestCodec.decodeElectLeaders(Map.of("electionType", "UNCLEAN"))).getMessage());
    }

    @Test
    void weakConversionUtilitiesPreserveSourceSemantics() {
        assertEquals(List.of("a", "b"), OpsRequestCodec.toStringList(Arrays.asList(" a ", "b", "a", null, " ")));
        assertEquals(List.of(), OpsRequestCodec.toStringList("single"));
        assertEquals(List.of(" a ", "b"), OpsRequestCodec.toStringListLoose(Arrays.asList(" a ", "b", " ", null)));
        assertEquals(List.of("t1"), OpsRequestCodec.toStringListLoose("t1"));

        assertEquals(3, OpsRequestCodec.toInt("3.7", 1));
        assertEquals(1, OpsRequestCodec.toInt("bad", 1));
        assertNull(OpsRequestCodec.toLong("bad"));
        assertEquals(9L, OpsRequestCodec.toLong(" 9 ").longValue());
        assertEquals(4, OpsRequestCodec.toIntVal(4.8, 1));
        assertEquals(1, OpsRequestCodec.toIntVal("4", 1));
        assertEquals(0L, OpsRequestCodec.toLongVal("bad"));
        assertEquals(List.of(1, 2), OpsRequestCodec.toIntList(List.of("1", 2.9, "bad")));
        assertEquals(List.of(3), OpsRequestCodec.intListOfNumbers(List.of(3, "4")));
        assertNull(OpsRequestCodec.asString(null));
        assertEquals("7", OpsRequestCodec.asString(7));

        assertEquals("SET", OpsRequestCodec.normalizeMode(" set "));
        assertEquals("INCREASE", OpsRequestCodec.normalizeMode("weird"));
        assertEquals("INCREASE", OpsRequestCodec.normalizeMode(null));
        assertEquals("LATEST", OpsRequestCodec.normalizeUpper(null, "LATEST"));
        assertEquals("OFFSET", OpsRequestCodec.normalizeUpper(" offset ", "OFFSET"));
    }
}
