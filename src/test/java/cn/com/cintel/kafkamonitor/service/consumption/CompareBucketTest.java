package cn.com.cintel.kafkamonitor.service.consumption;

import cn.com.cintel.kafkamonitor.dto.ConsumptionStatResult;
import cn.com.cintel.kafkamonitor.entity.ConsumerHourlyStat;
import cn.com.cintel.kafkamonitor.entity.ProduceHourlyStat;
import cn.com.cintel.kafkamonitor.repository.ConsumerHourlyStatRepository;
import cn.com.cintel.kafkamonitor.repository.ConsumerStatTopicRepository;
import cn.com.cintel.kafkamonitor.repository.ProduceHourlyStatRepository;
import cn.com.cintel.kafkamonitor.repository.TopicRecordRepository;
import cn.com.cintel.kafkamonitor.service.ConsumptionStatService;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** 纯单测：步进 Clock 下跨小时边界的单次桶规划，以及 CompareResult.of 投影，不连 DB / Kafka。 */
class CompareBucketTest {

    /** 每次读取 instant() 步进一次，用于暴露「两次 query 各读一次时钟」的边界错位。 */
    private static final class SteppingClock extends Clock {
        private final List<Instant> instants;
        private int reads = 0;

        SteppingClock(Instant... instants) {
            this.instants = Arrays.asList(instants);
        }

        int reads() {
            return reads;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            Instant value = instants.get(Math.min(reads++, instants.size() - 1));
            return value;
        }
    }

    @Test
    void compareReadsClockOnceAndBothSidesShareBucketPlanAcrossHourBoundary() {
        SteppingClock clock = new SteppingClock(
                Instant.parse("2026-12-22T10:59:59.900Z"),
                Instant.parse("2026-12-22T11:00:00.100Z"));
        ConsumerStatTopicRepository topicRepo = mock(ConsumerStatTopicRepository.class);
        ConsumerHourlyStatRepository consumeRepo = mock(ConsumerHourlyStatRepository.class);
        ProduceHourlyStatRepository produceRepo = mock(ProduceHourlyStatRepository.class);
        TopicRecordRepository recordRepo = mock(TopicRecordRepository.class);

        LocalDateTime hour10 = LocalDateTime.of(2026, 12, 22, 10, 0);
        LocalDateTime hour11 = LocalDateTime.of(2026, 12, 22, 11, 0);
        when(consumeRepo.findByClusterNameAndTopicNameAndStatHourGreaterThanEqualAndStatHourLessThanOrderByStatHourAsc(
                anyString(), anyString(), any(), any()))
                .thenReturn(List.of(ConsumerHourlyStat.builder()
                        .statHour(hour10).clusterName("c").topicName("t").groupId("g1").msgCount(4L).build()));
        when(produceRepo.findByClusterNameAndTopicNameAndStatHourGreaterThanEqualAndStatHourLessThanOrderByStatHourAsc(
                anyString(), anyString(), any(), any()))
                .thenReturn(List.of(
                        ProduceHourlyStat.builder()
                                .statHour(hour10).clusterName("c").topicName("t").msgCount(7L).activeProducers(2).build(),
                        ProduceHourlyStat.builder()
                                .statHour(hour11).clusterName("c").topicName("t").msgCount(99L).activeProducers(1).build()));

        ConsumptionStatService service = new ConsumptionStatService(
                topicRepo, consumeRepo, produceRepo, recordRepo, null, clock);
        Map<String, Object> result = service.compare("c", "t", "HOUR", 3, null);

        assertEquals(1, clock.reads(), "compare 只应规划一次时间桶");
        LocalDateTime from = LocalDateTime.of(2026, 12, 22, 8, 0);
        LocalDateTime to = LocalDateTime.of(2026, 12, 22, 11, 0);
        verify(consumeRepo).findByClusterNameAndTopicNameAndStatHourGreaterThanEqualAndStatHourLessThanOrderByStatHourAsc(
                "c", "t", from, to);
        verify(produceRepo).findByClusterNameAndTopicNameAndStatHourGreaterThanEqualAndStatHourLessThanOrderByStatHourAsc(
                "c", "t", from, to);

        assertEquals(List.of("12-22 08:00", "12-22 09:00", "12-22 10:00"), result.get("buckets"));
        assertEquals(from, result.get("from"));
        assertEquals(to, result.get("to"));
        assertEquals("HOUR", result.get("granularity"));
        assertEquals(List.of(0L, 0L, 4L), result.get("consumeTotals"));
        assertEquals(List.of(0L, 0L, 7L), result.get("produceTotals"));
        assertEquals(4L, result.get("consumeGrandTotal"));
        assertEquals(7L, result.get("produceGrandTotal"));
        assertEquals(List.of("g1"), result.get("groups"));
        assertEquals(new ArrayList<>(List.of("clusterName", "topicName", "granularity", "from", "to",
                "buckets", "consumeTotals", "produceTotals", "consumeGrandTotal",
                "produceGrandTotal", "groups")), new ArrayList<>(result.keySet()));
    }

    @Test
    void compareResultOfProjectsConsumeMetadataAndBothTotals() {
        LocalDateTime from = LocalDateTime.of(2026, 12, 20, 0, 0);
        LocalDateTime to = LocalDateTime.of(2026, 12, 23, 0, 0);
        ConsumptionStatResult consume = ConsumptionStatResult.builder()
                .clusterName("c").topicName("t").type("CONSUME").granularity("DAY")
                .from(from).to(to).buckets(List.of("2026-12-20", "2026-12-21", "2026-12-22"))
                .totals(List.of(1L, 2L, 3L)).grandTotal(6L).groups(List.of("g1", "g2")).build();
        ConsumptionStatResult produce = ConsumptionStatResult.builder()
                .clusterName("c").topicName("t").type("PRODUCE").granularity("DAY")
                .from(from).to(to).buckets(consume.getBuckets())
                .totals(List.of(4L, 5L, 6L)).grandTotal(15L).groups(List.of()).build();

        CompareResult result = CompareResult.of(consume, produce);
        assertEquals("c", result.clusterName());
        assertEquals("t", result.topicName());
        assertEquals("DAY", result.granularity());
        assertEquals(from, result.from());
        assertEquals(to, result.to());
        assertEquals(consume.getBuckets(), result.buckets());
        assertEquals(consume.getTotals(), result.consumeTotals());
        assertEquals(produce.getTotals(), result.produceTotals());
        assertEquals(6L, result.consumeGrandTotal());
        assertEquals(15L, result.produceGrandTotal());
        assertEquals(List.of("g1", "g2"), result.groups());

        Map<String, Object> map = result.toMap();
        assertEquals(11, map.size());
        assertEquals(6L, map.get("consumeGrandTotal"));
        assertEquals(15L, map.get("produceGrandTotal"));
        assertEquals(consume.getGroups(), map.get("groups"));
    }
}
