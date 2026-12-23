package cn.com.cintel.kafkamonitor.service.consumption;

import cn.com.cintel.kafkamonitor.service.consumption.StatDeltaLedger.Baseline;
import cn.com.cintel.kafkamonitor.service.consumption.StatDeltaLedger.BaselineDecision;
import cn.com.cintel.kafkamonitor.service.consumption.StatDeltaLedger.BaselineKey;
import cn.com.cintel.kafkamonitor.service.consumption.StatDeltaLedger.RoundDecision;
import cn.com.cintel.kafkamonitor.service.consumption.StatDeltaLedger.Sample;
import cn.com.cintel.kafkamonitor.service.consumption.StatDeltaLedger.Side;
import cn.com.cintel.kafkamonitor.service.consumption.StatDeltaLedger.Stat;
import cn.com.cintel.kafkamonitor.service.consumption.StatDeltaLedger.StatDecision;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** 纯状态机单测：首次基线 / 重置归零 / delta / 脏键 / 活跃生产者=-1，不连 DB / Kafka / Spring。 */
class StatDeltaLedgerTest {

    private static BaselineKey consume(String topic, String group, int partition) {
        return BaselineKey.consume(topic, group, partition);
    }

    @Test
    void firstSampleCreatesBaselineOnly() {
        StatDeltaLedger ledger = new StatDeltaLedger(Map.of(), Map.of());
        BaselineKey key = consume("t", "g", 0);
        ledger.apply(Side.CONSUME, new Sample(key, 500L, null));

        RoundDecision d = ledger.decision();
        assertEquals(List.of(new BaselineDecision(key, 500L, true)), d.baselineSaves());
        assertTrue(d.statSaves().isEmpty());
        assertTrue(d.dirtyStatKeys().isEmpty());
        assertEquals(StatDeltaLedger.consumerStatKey("t", "g"), key.statKey());
    }

    @Test
    void consumeDeltaAggregatesPartitionsAndMarksDirtyKeys() {
        BaselineKey p0 = consume("t", "g", 0);
        BaselineKey p1 = consume("t", "g", 1);
        StatDeltaLedger ledger = new StatDeltaLedger(
                Map.of(p0, new Baseline(100L), p1, new Baseline(200L)),
                Map.of(p0.statKey(), new Stat(10L, null)));

        ledger.apply(Side.CONSUME, new Sample(p0, 130L, null));
        ledger.apply(Side.CONSUME, new Sample(p1, 240L, null));

        RoundDecision d = ledger.decision();
        assertEquals(2, d.baselineSaves().size());
        assertEquals(1, d.dirtyStatKeys().size());
        assertTrue(d.dirtyStatKeys().contains(p0.statKey()));
        assertEquals(1, d.statSaves().size());
        StatDecision stat = d.statSaves().get(0);
        assertEquals(p0.statKey(), stat.statKey());
        assertEquals("t", stat.topic());
        assertEquals("g", stat.groupId());
        assertEquals(80L, stat.msgCount()); // 初始 10 + delta 30 + 40
        assertEquals(2, d.baselineSaves().stream().filter(b -> !b.created()).count());
        assertEquals(240L, d.baselineSaves().get(1).lastOffset());
    }

    @Test
    void resetOrRollbackRefreshesBaselineWithoutDirtyStat() {
        BaselineKey key = consume("t", "g", 0);
        StatDeltaLedger ledger = new StatDeltaLedger(Map.of(key, new Baseline(500L)), Map.of());

        ledger.apply(Side.CONSUME, new Sample(key, 10L, null));

        RoundDecision d = ledger.decision();
        assertEquals(10L, d.baselineSaves().get(0).lastOffset());
        assertFalse(d.baselineSaves().get(0).created());
        assertTrue(d.statSaves().isEmpty());
        assertTrue(d.dirtyStatKeys().isEmpty());
    }

    @Test
    void produceUnknownProducersMinusOneStillDirtiesStatWithoutOverwriting() {
        BaselineKey key = BaselineKey.produce("t");
        StatDeltaLedger ledger = new StatDeltaLedger(
                Map.of(key, new Baseline(100L)), Map.of("t", new Stat(50L, 3)));

        ledger.apply(Side.PRODUCE, new Sample(key, 100L, -1));

        RoundDecision d = ledger.decision();
        assertEquals(1, d.statSaves().size());
        assertEquals(50L, d.statSaves().get(0).msgCount());
        assertNull(d.statSaves().get(0).activeProducers()); // -1 表示未知，不覆盖为 -1
        assertTrue(d.dirtyStatKeys().contains("t"));
        assertEquals(100L, d.baselineSaves().get(0).lastOffset());
    }

    @Test
    void produceDeltaAndKnownProducersUpdateStat() {
        BaselineKey key = BaselineKey.produce("t");
        StatDeltaLedger ledger = new StatDeltaLedger(Map.of(key, new Baseline(20L)), Map.of());

        ledger.apply(Side.PRODUCE, new Sample(key, 35L, 2));

        RoundDecision d = ledger.decision();
        assertEquals(1, d.statSaves().size());
        assertEquals(15L, d.statSaves().get(0).msgCount());
        assertEquals(2, d.statSaves().get(0).activeProducers());
        assertNull(d.statSaves().get(0).groupId());
        assertEquals(35L, d.baselineSaves().get(0).lastOffset());
    }
}
