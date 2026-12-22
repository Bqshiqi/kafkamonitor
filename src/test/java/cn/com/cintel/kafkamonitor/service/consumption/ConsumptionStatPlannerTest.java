package cn.com.cintel.kafkamonitor.service.consumption;

import cn.com.cintel.kafkamonitor.service.consumption.ConsumptionStatPlanner.BucketPlan;
import cn.com.cintel.kafkamonitor.service.consumption.ConsumptionStatPlanner.ConsumeAggregate;
import cn.com.cintel.kafkamonitor.service.consumption.ConsumptionStatPlanner.HourlyRow;
import cn.com.cintel.kafkamonitor.service.consumption.ConsumptionStatPlanner.ProduceAggregate;
import cn.com.cintel.kafkamonitor.service.consumption.ConsumptionStatPlanner.SeriesPoint;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

/** 纯函数单测：固定 Clock / now，不连 DB、Kafka，不启动 Spring Context。 */
class ConsumptionStatPlannerTest {

    private static final LocalDateTime NOW = LocalDateTime.of(2026, 12, 22, 10, 37, 42, 123_456_789);

    private static HourlyRow produceRow(int hour, Long count, Integer producers) {
        return new HourlyRow(NOW.withHour(hour).withMinute(31), "t", null, count, producers);
    }

    private static HourlyRow consumeRow(int hour, Long count, String group) {
        return new HourlyRow(NOW.withHour(hour).withMinute(31), "t", group, count, null);
    }

    @Test
    void bucketBoundariesGranularityAndLimit() {
        BucketPlan hour = ConsumptionStatPlanner.generateBuckets(NOW, "HOUR", 3);
        assertEquals(3, hour.times().size());
        assertEquals(LocalDateTime.of(2026, 12, 22, 8, 0), hour.from());
        assertEquals(LocalDateTime.of(2026, 12, 22, 11, 0), hour.to());
        assertEquals(LocalDateTime.of(2026, 12, 22, 8, 0), hour.times().get(0));
        assertEquals(LocalDateTime.of(2026, 12, 22, 10, 0), hour.times().get(2));
        assertEquals("12-22 08:00", hour.labels().get(0));
        assertFalse(hour.byDay());

        BucketPlan day = ConsumptionStatPlanner.generateBuckets(NOW, "DAY", 3);
        assertEquals(3, day.times().size());
        assertEquals(LocalDateTime.of(2026, 12, 20, 0, 0), day.from());
        assertEquals(LocalDateTime.of(2026, 12, 23, 0, 0), day.to());
        assertEquals("2026-12-20", day.labels().get(0));
        assertTrue(day.byDay());

        // 上限截断与默认值
        assertEquals(168, ConsumptionStatPlanner.generateBuckets(NOW, "HOUR", 999).times().size());
        assertEquals(7, ConsumptionStatPlanner.generateBuckets(NOW, "DAY", 999).times().size());
        assertEquals(24, ConsumptionStatPlanner.generateBuckets(NOW, "HOUR", 0).times().size());
        assertEquals(7, ConsumptionStatPlanner.generateBuckets(NOW, "DAY", null).times().size());
        assertEquals(1, ConsumptionStatPlanner.generateBuckets(NOW, "HOUR", 1).times().size());

        // 固定 Clock：now 由调用方注入，规划器本身不读真实时钟
        Clock fixed = Clock.fixed(Instant.parse("2026-12-22T02:37:42Z"), ZoneOffset.UTC);
        assertEquals(LocalDateTime.of(2026, 12, 22, 2, 0),
                LocalDateTime.now(fixed).withMinute(0).withSecond(0).withNano(0));
    }

    @Test
    void aggregateSeriesNullHandlingSortingAndFilterRecompute() {
        BucketPlan plan = ConsumptionStatPlanner.generateBuckets(NOW, "HOUR", 3); // 08/09/10

        ProduceAggregate produce = ConsumptionStatPlanner.aggregateProduce(
                List.of(produceRow(8, 10L, 2), produceRow(8, 5L, 3),
                        produceRow(9, null, null), produceRow(10, 7L, null)),
                plan, "生产量");
        assertArrayEquals(new long[]{15L, 0L, 7L}, produce.totals());
        assertEquals(Arrays.asList(15L, 0L, 7L), produce.series().get(0).values());
        assertEquals(22L, produce.series().get(0).total());
        assertEquals(2.5d, produce.avgActiveProducers());

        List<HourlyRow> consumeRows = List.of(
                consumeRow(8, 4L, "g2"), consumeRow(9, 100L, "g1"),
                consumeRow(10, 6L, "g2"), consumeRow(8, null, "g1"));
        ConsumeAggregate consume = ConsumptionStatPlanner.aggregateConsume(consumeRows, plan, null);
        assertEquals(List.of("g1", "g2"), consume.series().stream().map(SeriesPoint::name).collect(Collectors.toList()));
        assertEquals(List.of("g1", "g2"), consume.groupNames());
        assertArrayEquals(new long[]{4L, 100L, 6L}, consume.totals());
        assertEquals(100L, consume.series().get(0).total());

        ConsumeAggregate filtered = ConsumptionStatPlanner.aggregateConsume(consumeRows, plan, Set.of("g2"));
        assertEquals(1, filtered.series().size());
        assertArrayEquals(new long[]{4L, 0L, 6L}, filtered.totals());
    }

    @Test
    void declineStatesCoverageAndThresholds() {
        // detectHour = 09:00, window = [07:00, 10:00), hours = 2 → 桶 07/08/09
        List<HourlyRow> rows = List.of(
                declineRow("t_hit", 7, 1000L), declineRow("t_hit", 8, 1000L), declineRow("t_hit", 9, 100L),
                declineRow("t_normal", 7, 1000L), declineRow("t_normal", 8, 1000L), declineRow("t_normal", 9, 900L),
                declineRow("t_low", 7, 50L), declineRow("t_low", 8, 50L), declineRow("t_low", 9, 0L),
                declineRow("t_sparse", 7, 1000L), declineRow("t_sparse", 9, 0L));

        DeclineReport report = ConsumptionStatPlanner.analyzeDecline(NOW, rows, "c", null, 2, 0.5, 100L);
        assertEquals(2, report.baselineHours());
        assertEquals(0.5d, report.threshold());
        assertEquals(100L, report.minBaseline());
        assertEquals("12-22 09:00", report.detectHour());
        assertEquals("12-22 07:00", report.baselineFrom());
        assertEquals(4, report.all().size());

        java.util.Map<String, DeclineHit> byTopic = report.all().stream()
                .collect(Collectors.toMap(DeclineHit::topicName, Function.identity()));
        assertEquals("HIT", byTopic.get("t_hit").status());
        assertEquals(90.0d, byTopic.get("t_hit").dropPercent());
        assertEquals(2, byTopic.get("t_hit").coveredHours());
        assertTrue(byTopic.get("t_hit").detectCovered());
        assertEquals("g1", byTopic.get("t_hit").groupId());
        assertEquals(100L, byTopic.get("t_hit").current());
        assertEquals(1000.0d, byTopic.get("t_hit").baseline());

        assertEquals("NORMAL", byTopic.get("t_normal").status());
        assertEquals("INSUFFICIENT", byTopic.get("t_low").status());     // 基线低于 minBaseline
        assertEquals("INSUFFICIENT", byTopic.get("t_sparse").status());  // 基线覆盖小时不足 2

        // 仅 HIT 进入 items，且 items 来自排序后的 all
        assertEquals(1, report.items().size());
        assertEquals("t_hit", report.items().get(0).topicName());
        assertEquals(1, report.toMap().get("hitCount"));
        assertEquals(4, report.toMap().get("checkedCount"));

        // 参数裁剪
        DeclineReport clamped = ConsumptionStatPlanner.analyzeDecline(NOW, List.of(), "c", null, 99, 0.0, null);
        assertEquals(48, clamped.baselineHours());
        assertEquals(0.01d, clamped.threshold());
        assertEquals(100L, clamped.minBaseline());
    }

    private static HourlyRow declineRow(String topic, int hour, long count) {
        return new HourlyRow(NOW.withHour(hour).withMinute(10), topic, "g1", count, null);
    }

    @Test
    void deltaClampsNegativeAndZeroToZero() {
        assertEquals(0L, ConsumptionStatPlanner.delta(5L, 10L));   // 位点重置
        assertEquals(0L, ConsumptionStatPlanner.delta(10L, 10L));  // 无新增
        assertEquals(7L, ConsumptionStatPlanner.delta(17L, 10L));  // 正常增量
        assertEquals(0L, ConsumptionStatPlanner.delta(0L, 0L));
    }
}
