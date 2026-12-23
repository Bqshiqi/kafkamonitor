package cn.com.cintel.kafkamonitor.service.consumption;

import cn.com.cintel.kafkamonitor.entity.ConsumerHourlyStat;
import cn.com.cintel.kafkamonitor.entity.ConsumerOffsetBaseline;
import cn.com.cintel.kafkamonitor.entity.ProduceHourlyStat;
import cn.com.cintel.kafkamonitor.entity.TopicOffsetBaseline;
import cn.com.cintel.kafkamonitor.service.consumption.StatDeltaLedger.BaselineKey;
import cn.com.cintel.kafkamonitor.service.consumption.StatDeltaLedger.RoundDecision;
import cn.com.cintel.kafkamonitor.service.consumption.StatDeltaLedger.Sample;
import cn.com.cintel.kafkamonitor.service.consumption.StatDeltaLedger.Side;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：两侧 hydration、decision→entity 更新、基线键与 -1 活跃生产者语义，不连 DB / Spring。 */
class StatRoundMappingTest {

    private static final LocalDateTime STAT_HOUR = LocalDateTime.of(2026, 12, 22, 10, 0);
    private static final LocalDateTime NOW = LocalDateTime.of(2026, 12, 22, 10, 37);

    @Test
    void consumeSideHydratesKeysAndUpdatesEntities() {
        StatRoundMapping<ConsumerOffsetBaseline, ConsumerHourlyStat> mapping =
                StatRoundMapping.consumeSide("c", STAT_HOUR);
        ConsumerOffsetBaseline b0 = ConsumerOffsetBaseline.builder()
                .clusterName("c").topicName("t").groupId("g").partition(0).lastOffset(100L).build();
        ConsumerOffsetBaseline b1 = ConsumerOffsetBaseline.builder()
                .clusterName("c").topicName("t").groupId("g").partition(1).lastOffset(null).build();
        ConsumerHourlyStat stat = ConsumerHourlyStat.builder()
                .statHour(STAT_HOUR).clusterName("c").topicName("t").groupId("g")
                .msgCount(null).build();

        BaselineKey k0 = mapping.baselineKey(b0);
        assertEquals(BaselineKey.consume("t", "g", 0), k0);
        assertEquals(100L, mapping.hydrateBaseline(b0).lastOffset());
        assertEquals(0L, mapping.hydrateBaseline(b1).lastOffset());
        assertEquals(StatDeltaLedger.consumerStatKey("t", "g"), mapping.statKey(stat));
        assertEquals(0L, mapping.hydrateStat(stat).msgCount());
        assertNull(mapping.hydrateStat(stat).activeProducers());

        List<ConsumerOffsetBaseline> savedBaselines = new ArrayList<>();
        List<ConsumerHourlyStat> savedStats = new ArrayList<>();
        RoundDecision decision = mapping.persist(Side.CONSUME, List.of(b0, b1), List.of(stat),
                List.of(new Sample(k0, 130L, null),
                        new Sample(mapping.baselineKey(b1), 50L, null)),
                NOW, savedBaselines::addAll, savedStats::addAll);

        assertEquals(80L, decision.statSaves().get(0).msgCount()); // delta 30 + 50
        assertSame(b0, savedBaselines.get(0));
        assertEquals(130L, b0.getLastOffset());
        assertEquals(NOW, b0.getUpdatedAt());
        assertSame(stat, savedStats.get(0));
        assertEquals(80L, stat.getMsgCount());
        assertEquals(NOW, stat.getUpdatedAt());
    }

    @Test
    void consumeSideFirstBaselineCreatesOnlyBaselineAndResetDoesNotDirtyStat() {
        StatRoundMapping<ConsumerOffsetBaseline, ConsumerHourlyStat> mapping =
                StatRoundMapping.consumeSide("c", STAT_HOUR);
        List<ConsumerOffsetBaseline> savedBaselines = new ArrayList<>();
        List<ConsumerHourlyStat> savedStats = new ArrayList<>();

        mapping.persist(Side.CONSUME, List.of(), List.of(),
                List.of(new Sample(BaselineKey.consume("t", "g", 2), 500L, null)),
                NOW, savedBaselines::addAll, savedStats::addAll);

        assertEquals(1, savedBaselines.size());
        assertTrue(savedStats.isEmpty());
        ConsumerOffsetBaseline created = savedBaselines.get(0);
        assertEquals("c", created.getClusterName());
        assertEquals("t", created.getTopicName());
        assertEquals("g", created.getGroupId());
        assertEquals(2, created.getPartition());
        assertEquals(500L, created.getLastOffset());
        assertEquals(NOW, created.getUpdatedAt());

        // 位点重置：刷新基线但不标脏统计
        savedBaselines.clear();
        mapping.persist(Side.CONSUME, List.of(created), List.of(),
                List.of(new Sample(BaselineKey.consume("t", "g", 2), 10L, null)),
                NOW, savedBaselines::addAll, savedStats::addAll);
        assertEquals(10L, savedBaselines.get(0).getLastOffset());
        assertTrue(savedStats.isEmpty());

        // 正常增量时新建统计实体
        mapping.persist(Side.CONSUME, List.of(savedBaselines.get(0)), List.of(),
                List.of(new Sample(BaselineKey.consume("t", "g", 2), 25L, null)),
                NOW, savedBaselines::addAll, savedStats::addAll);
        assertEquals(1, savedStats.size());
        ConsumerHourlyStat newStat = savedStats.get(0);
        assertEquals(STAT_HOUR, newStat.getStatHour());
        assertEquals("c", newStat.getClusterName());
        assertEquals("t", newStat.getTopicName());
        assertEquals("g", newStat.getGroupId());
        assertEquals(15L, newStat.getMsgCount());
        assertEquals(NOW, newStat.getUpdatedAt());
    }

    @Test
    void produceSideBaselineKeyAndUnknownProducersMinusOne() {
        StatRoundMapping<TopicOffsetBaseline, ProduceHourlyStat> mapping =
                StatRoundMapping.produceSide("c", STAT_HOUR);
        TopicOffsetBaseline base = TopicOffsetBaseline.builder()
                .clusterName("c").topicName("t").lastOffset(100L).build();
        ProduceHourlyStat stat = ProduceHourlyStat.builder()
                .statHour(STAT_HOUR).clusterName("c").topicName("t")
                .msgCount(50L).activeProducers(3).build();

        BaselineKey key = mapping.baselineKey(base);
        assertEquals(BaselineKey.produce("t"), key);
        assertEquals("t", key.statKey());
        assertEquals(100L, mapping.hydrateBaseline(base).lastOffset());
        assertEquals("t", mapping.statKey(stat));
        assertEquals(50L, mapping.hydrateStat(stat).msgCount());
        assertEquals(3, mapping.hydrateStat(stat).activeProducers());

        List<TopicOffsetBaseline> savedBaselines = new ArrayList<>();
        List<ProduceHourlyStat> savedStats = new ArrayList<>();
        mapping.persist(Side.PRODUCE, List.of(base), List.of(stat),
                List.of(new Sample(key, 100L, -1)), NOW, savedBaselines::addAll, savedStats::addAll);

        assertEquals(1, savedStats.size());
        assertEquals(50L, stat.getMsgCount());
        assertEquals(3, stat.getActiveProducers()); // -1 不覆盖既有计数
        assertEquals(NOW, stat.getUpdatedAt());
        assertEquals(100L, base.getLastOffset());

        // 已知生产者计数覆盖
        savedStats.clear();
        mapping.persist(Side.PRODUCE, List.of(base), List.of(stat),
                List.of(new Sample(key, 130L, 2)), NOW, savedBaselines::addAll, savedStats::addAll);
        assertEquals(80L, stat.getMsgCount());
        assertEquals(2, stat.getActiveProducers());
    }

    @Test
    void produceSideCreatesEntitiesWithDefaults() {
        StatRoundMapping<TopicOffsetBaseline, ProduceHourlyStat> mapping =
                StatRoundMapping.produceSide("c", STAT_HOUR);
        List<TopicOffsetBaseline> savedBaselines = new ArrayList<>();
        List<ProduceHourlyStat> savedStats = new ArrayList<>();

        mapping.persist(Side.PRODUCE, List.of(), List.of(),
                List.of(new Sample(BaselineKey.produce("t"), 200L, 0)),
                NOW, savedBaselines::addAll, savedStats::addAll);

        assertTrue(savedStats.isEmpty()); // 首次仅建基线
        assertEquals(1, savedBaselines.size());
        assertEquals("c", savedBaselines.get(0).getClusterName());
        assertEquals("t", savedBaselines.get(0).getTopicName());
        assertEquals(200L, savedBaselines.get(0).getLastOffset());

        mapping.persist(Side.PRODUCE, savedBaselines, List.of(),
                List.of(new Sample(BaselineKey.produce("t"), 210L, 0)),
                NOW, savedBaselines::addAll, savedStats::addAll);
        assertEquals(1, savedStats.size());
        ProduceHourlyStat created = savedStats.get(0);
        assertEquals(STAT_HOUR, created.getStatHour());
        assertEquals("c", created.getClusterName());
        assertEquals("t", created.getTopicName());
        assertEquals(10L, created.getMsgCount());
        assertEquals(0, created.getActiveProducers());
        assertEquals(NOW, created.getUpdatedAt());
    }
}
