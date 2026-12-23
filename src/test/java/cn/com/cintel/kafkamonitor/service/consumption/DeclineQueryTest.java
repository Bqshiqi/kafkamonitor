package cn.com.cintel.kafkamonitor.service.consumption;

import cn.com.cintel.kafkamonitor.entity.ConsumerHourlyStat;
import cn.com.cintel.kafkamonitor.repository.ConsumerHourlyStatRepository;
import cn.com.cintel.kafkamonitor.service.ConsumptionStatService;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** 骤降查询单一 seam 契约单测：过滤 / 窗口 / 映射 / Map 委托口径一致，不启动 Spring Context。 */
class DeclineQueryTest {

    private static final Clock FIXED = Clock.fixed(Instant.parse("2026-12-22T02:37:42Z"), ZoneId.of("Asia/Shanghai"));
    // LocalDateTime.now(FIXED) = 2026-12-22 10:37:42；baselineHours=2 → 检测点 09:00，窗口 [07:00, 10:00)
    private static final LocalDateTime FROM = LocalDateTime.of(2026, 12, 22, 7, 0);
    private static final LocalDateTime TO = LocalDateTime.of(2026, 12, 22, 10, 0);

    private static ConsumerHourlyStat row(String topic, String group, int hour, long count) {
        return ConsumerHourlyStat.builder()
                .clusterName("c").topicName(topic).groupId(group)
                .statHour(LocalDateTime.of(2026, 12, 22, hour, 15))
                .msgCount(count).build();
    }

    private static DefaultConsumptionStatSource source(ConsumerHourlyStatRepository repo) {
        return new DefaultConsumptionStatSource(null, null, null, null, repo, FIXED);
    }

    @Test
    void sourceAppliesWindowTopicAndGroupFiltersAndMapsHourlyRows() {
        ConsumerHourlyStatRepository repo = mock(ConsumerHourlyStatRepository.class);
        when(repo.findByClusterNameAndStatHourGreaterThanEqualAndStatHourLessThanOrderByStatHourAsc(
                "c", FROM, TO)).thenReturn(List.of(
                row("t_hit", "g1", 7, 1000L), row("t_hit", "g1", 8, 1000L),
                row("t_hit", "g1", 9, 100L),
                row("t_hit", "g2", 7, 1000L), row("t_hit", "g2", 8, 1000L),
                row("t_hit", "g2", 9, 1000L),
                row("t_other", "g1", 7, 1000L), row("t_other", "g1", 8, 1000L),
                row("t_other", "g1", 9, 100L),
                row("t_hit", "g1", 10, 0L))); // 当前小时在窗口外

        DeclineReport report = source(repo).declineReport("c", "t_hit", List.of(" g1 ", ""), 2, 0.5, 100L);

        verify(repo, times(1)).findByClusterNameAndStatHourGreaterThanEqualAndStatHourLessThanOrderByStatHourAsc(
                "c", FROM, TO);
        assertEquals("12-22 09:00", report.detectHour());
        assertEquals("12-22 07:00", report.baselineFrom());
        assertEquals(2, report.baselineHours());
        assertEquals(1, report.all().size());
        assertEquals(1, report.items().size());
        assertEquals("t_hit", report.items().get(0).topicName());
        assertEquals("g1", report.items().get(0).groupId());
        assertEquals(90.0, report.items().get(0).dropPercent());
        assertEquals("HIT", report.items().get(0).status());
    }

    @Test
    void serviceDelegatesToSourceAndPreservesMapContract() {
        ConsumerHourlyStatRepository repo = mock(ConsumerHourlyStatRepository.class);
        DeclineReport expected = new DeclineReport("c", null, "12-22 09:00", "12-22 07:00",
                2, 0.5, 100L, List.of(), List.of());
        ConsumptionStatSource source = mock(ConsumptionStatSource.class);
        when(source.declineReport("c", null, null, 2, 0.5, 100L)).thenReturn(expected);

        ConsumptionStatService service = new ConsumptionStatService(
                null, repo, null, null, source, FIXED);
        Map<String, Object> actual = service.declineReport("c", null, null, 2, 0.5, 100L);

        assertEquals(expected.toMap(), actual);
        assertEquals(11, actual.size());
        assertEquals(0, actual.get("hitCount"));
        assertEquals(0, actual.get("checkedCount"));
        verifyNoInteractions(repo);
    }

    @Test
    void alertHitsDefaultDelegatesToSameReportItems() {
        ConsumerHourlyStatRepository repo = mock(ConsumerHourlyStatRepository.class);
        when(repo.findByClusterNameAndStatHourGreaterThanEqualAndStatHourLessThanOrderByStatHourAsc(
                "c", FROM, TO)).thenReturn(List.of(
                row("t_hit", "g1", 7, 1000L), row("t_hit", "g1", 8, 1000L),
                row("t_hit", "g1", 9, 100L)));

        ConsumptionStatSource source = source(repo);
        List<DeclineHit> hits = source.declineHits("c", null, null, 2, 0.5, 100L);

        assertEquals(1, hits.size());
        assertEquals(hits, source.declineReport("c", null, null, 2, 0.5, 100L).items());
    }
}
