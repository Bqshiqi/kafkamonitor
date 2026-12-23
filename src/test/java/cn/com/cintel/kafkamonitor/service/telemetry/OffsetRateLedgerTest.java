package cn.com.cintel.kafkamonitor.service.telemetry;

import cn.com.cintel.kafkamonitor.service.telemetry.OffsetRateLedger.Kind;
import cn.com.cintel.kafkamonitor.service.telemetry.OffsetRateLedger.RoundResult;
import cn.com.cintel.kafkamonitor.service.telemetry.OffsetRateLedger.SampleResult;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：首采哨兵 / delta / 归一化 / evicted / 失败不清空，不连 DB / Kafka / Spring。 */
class OffsetRateLedgerTest {

    private static final LocalDateTime T0 = LocalDateTime.of(2026, 12, 22, 10, 0, 0);

    @Test
    void keyPrefixesAlignWithTopicAndGroupConvention() {
        assertEquals("topic:c:t", OffsetRateLedger.key(Kind.PRODUCE, "c", "t"));
        assertEquals("group:c:g", OffsetRateLedger.key(Kind.CONSUME, "c", "g"));
    }

    @Test
    void firstSampleSentinelAndNormalizedDelta() {
        OffsetRateLedger ledger = new OffsetRateLedger();

        RoundResult first = ledger.sample(Kind.PRODUCE, "c", Map.of("t", 100L), T0);
        assertEquals(1, first.samples().size());
        assertTrue(first.samples().get(0).firstSample());
        assertEquals(0.0, first.samples().get(0).rate());
        assertEquals(0.0, first.totalRate());
        assertEquals(0, first.evicted());

        // 120 秒 200 条 → 100 条/分钟
        RoundResult second = ledger.sample(Kind.PRODUCE, "c", Map.of("t", 300L), T0.plusSeconds(120));
        SampleResult s = second.samples().get(0);
        assertFalse(s.firstSample());
        assertEquals(100.0, s.rate());
        assertEquals(100.0, second.totalRate());

        // offset 回退（重建/compact）归 0
        RoundResult rollback = ledger.sample(Kind.PRODUCE, "c", Map.of("t", 50L), T0.plusSeconds(180));
        assertEquals(0.0, rollback.samples().get(0).rate());
    }

    @Test
    void evictedCountsOnlyMissingNamesInSameNamespaceAndCluster() {
        OffsetRateLedger ledger = new OffsetRateLedger();
        Map<String, Long> initial = new LinkedHashMap<>();
        initial.put("t1", 10L);
        initial.put("t2", 20L);
        ledger.sample(Kind.PRODUCE, "c", initial, T0);
        ledger.sample(Kind.CONSUME, "c", Map.of("g", 5L), T0);

        RoundResult round = ledger.sample(Kind.PRODUCE, "c", Map.of("t1", 30L), T0.plusSeconds(60));
        assertEquals(1, round.evicted());
        assertEquals(20.0, round.totalRate()); // t1: 20 条 / 60 秒

        // 同命名空间不同集群互不影响
        assertEquals(0, ledger.sample(Kind.PRODUCE, "other", Map.of("t1", 1L), T0).evicted());
    }

    @Test
    void emptySampleSkipsEvictionToPreserveBaselines() {
        OffsetRateLedger ledger = new OffsetRateLedger();
        ledger.sample(Kind.CONSUME, "c", Map.of("g", 10L), T0);

        RoundResult failed = ledger.sample(Kind.CONSUME, "c", Map.of(), T0.plusSeconds(60));
        assertEquals(0, failed.evicted());
        assertTrue(failed.samples().isEmpty());

        // 有效基线仍在：120 秒 40 条 → 20 条/分钟
        RoundResult recovered = ledger.sample(Kind.CONSUME, "c", Map.of("g", 50L), T0.plusSeconds(120));
        assertEquals(20.0, recovered.totalRate());
        assertEquals(0, recovered.evicted());
    }
}
