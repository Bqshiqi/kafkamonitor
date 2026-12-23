package cn.com.cintel.kafkamonitor.service.inspection;

import cn.com.cintel.kafkamonitor.dto.InspectionDimensionResult;
import cn.com.cintel.kafkamonitor.dto.InspectionItemResult;
import cn.com.cintel.kafkamonitor.dto.InspectionReportResult;
import cn.com.cintel.kafkamonitor.dto.InspectionReportSummary;
import cn.com.cintel.kafkamonitor.entity.InspectionItem;
import cn.com.cintel.kafkamonitor.entity.InspectionReport;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** InspectionReportMapper 纯单测：往返映射、null 归一、空维度与 capped 语义。 */
class InspectionReportMapperTest {

    private static final LocalDateTime START = LocalDateTime.of(2026, 12, 22, 10, 0);
    private static final LocalDateTime END = LocalDateTime.of(2026, 12, 22, 10, 0, 5);
    private static final LocalDateTime CREATED = LocalDateTime.of(2026, 12, 22, 12, 0);

    private static InspectionItemResult item(String category, String status, String severity) {
        return InspectionItemResult.builder()
                .category(category).categoryName("集群与 Broker")
                .itemCode("CLUSTER_BROKER_ONLINE").itemName("Broker 在线数")
                .status(status).metricValue("2/2").threshold(">= 80%")
                .severity(severity).message("在线").suggestion("无需处理")
                .build();
    }

    private static InspectionReportResult fullResult() {
        InspectionItemResult i = item("CLUSTER", "PASS", "警告");
        List<InspectionDimensionResult> dims = List.of(InspectionDimensionResult.builder()
                .code("CLUSTER").name("集群与 Broker").weight(30).score(100)
                .grade("EXCELLENT").totalItems(1).passedCount(1)
                .items(List.of(i)).build());
        return InspectionReportResult.builder()
                .reportNo("INS-20261222100000").id(7L).clusterName("c1")
                .score(100).grade("EXCELLENT").gradeName("优秀")
                .totalItems(1).passedCount(1).warnCount(0).failedCount(0).collectFailedCount(0)
                .triggerType("MANUAL").rangeType("REALTIME")
                .startTime(START).endTime(END).durationMs(5000L).capped(false)
                .dimensions(dims).build();
    }

    @Test
    void toEntityAndToItemEntitiesKeepAllColumnValues() {
        InspectionReportResult r = fullResult();
        InspectionReport entity = InspectionReportMapper.toEntity(r, "alice", CREATED);

        assertEquals("INS-20261222100000", entity.getReportNo());
        assertEquals("c1", entity.getClusterName());
        assertEquals(100, entity.getScore());
        assertEquals("EXCELLENT", entity.getGrade());
        assertEquals("优秀", entity.getGradeName());
        assertEquals(1, entity.getTotalItems());
        assertEquals(1, entity.getPassedCount());
        assertEquals(0, entity.getWarnCount());
        assertEquals(0, entity.getFailedCount());
        assertEquals(0, entity.getCollectFailedCount());
        assertEquals("MANUAL", entity.getTriggerType());
        assertEquals("REALTIME", entity.getRangeType());
        assertEquals(Boolean.FALSE, entity.getCapped());
        assertEquals(5000L, entity.getDurationMs());
        assertEquals(START, entity.getStartTime());
        assertEquals(END, entity.getEndTime());
        assertEquals("alice", entity.getCreatedBy());
        assertEquals(CREATED, entity.getCreatedAt());

        List<InspectionItem> rows = InspectionReportMapper.toItemEntities(r, 42L);
        assertEquals(1, rows.size());
        InspectionItem row = rows.get(0);
        assertEquals(42L, row.getReportId());
        assertEquals("CLUSTER", row.getCategory());
        assertEquals("集群与 Broker", row.getCategoryName());
        assertEquals("CLUSTER_BROKER_ONLINE", row.getItemCode());
        assertEquals("Broker 在线数", row.getItemName());
        assertEquals("PASS", row.getStatus());
        assertEquals("2/2", row.getMetricValue());
        assertEquals(">= 80%", row.getThreshold());
        assertEquals("警告", row.getSeverity());
        assertEquals("在线", row.getMessage());
        assertEquals("无需处理", row.getSuggestion());
    }

    @Test
    void roundTripThroughEntitiesReconstructsResultAndDimensions() {
        InspectionReportResult original = fullResult();
        InspectionReport entity = InspectionReportMapper.toEntity(original, "alice", CREATED);
        entity.setId(7L);
        List<InspectionItem> rows = InspectionReportMapper.toItemEntities(original, 7L);

        InspectionReportResult restored = InspectionReportMapper.toResult(
                entity, InspectionReportMapper.toItemResults(rows));

        assertEquals(7L, restored.getId());
        assertEquals(original.getReportNo(), restored.getReportNo());
        assertEquals(original.getClusterName(), restored.getClusterName());
        assertEquals(original.getScore(), restored.getScore());
        assertEquals(original.getGrade(), restored.getGrade());
        assertEquals(original.getGradeName(), restored.getGradeName());
        assertEquals(original.getTotalItems(), restored.getTotalItems());
        assertEquals(original.getPassedCount(), restored.getPassedCount());
        assertEquals(original.getDurationMs(), restored.getDurationMs());
        assertEquals(original.isCapped(), restored.isCapped());
        assertEquals(original.getStartTime(), restored.getStartTime());
        assertEquals(original.getEndTime(), restored.getEndTime());
        assertEquals(1, restored.getDimensions().size());
        assertEquals("CLUSTER", restored.getDimensions().get(0).getCode());
        assertEquals(100, restored.getDimensions().get(0).getScore());
        assertEquals(original.getDimensions().get(0).getItems(), restored.getDimensions().get(0).getItems());
    }

    @Test
    void toSummaryProjectsListFieldsAndNormalizesNulls() {
        InspectionReport entity = InspectionReport.builder()
                .id(7L).reportNo("INS-1").clusterName("c1").grade("WARN")
                .triggerType("SCHEDULE").createdAt(CREATED).build();

        InspectionReportSummary s = InspectionReportMapper.toSummary(entity);

        assertEquals(7L, s.getId());
        assertEquals("INS-1", s.getReportNo());
        assertEquals("c1", s.getClusterName());
        assertEquals(0, s.getScore());
        assertEquals("WARN", s.getGrade());
        assertNull(s.getGradeName());
        assertEquals(0, s.getTotalItems());
        assertEquals(0, s.getPassedCount());
        assertEquals(0, s.getWarnCount());
        assertEquals(0, s.getFailedCount());
        assertEquals(0, s.getCollectFailedCount());
        assertEquals("SCHEDULE", s.getTriggerType());
        assertEquals(CREATED, s.getCreatedAt());
    }

    @Test
    void nullEntityFieldsNormalizeToZeroAndFalse() {
        InspectionReport entity = InspectionReport.builder().build();

        InspectionReportResult r = InspectionReportMapper.toResult(entity, List.of());

        assertEquals(0, r.getScore());
        assertEquals(0, r.getTotalItems());
        assertEquals(0, r.getPassedCount());
        assertEquals(0, r.getWarnCount());
        assertEquals(0, r.getFailedCount());
        assertEquals(0, r.getCollectFailedCount());
        assertEquals(0L, r.getDurationMs());
        assertFalse(r.isCapped());
        assertTrue(r.getDimensions().isEmpty());
    }

    @Test
    void emptyOrNullDimensionsProduceEmptyItemRows() {
        InspectionReportResult nullDims = InspectionReportResult.builder().build();
        assertTrue(InspectionReportMapper.toItemEntities(nullDims, 1L).isEmpty());

        InspectionReportResult nullItems = InspectionReportResult.builder()
                .dimensions(List.of(InspectionDimensionResult.builder().code("CLUSTER").build()))
                .build();
        assertTrue(InspectionReportMapper.toItemEntities(nullItems, 1L).isEmpty());

        assertTrue(InspectionReportMapper.toItemResults(null).isEmpty());
        assertTrue(InspectionReportMapper.toItemResults(List.of()).isEmpty());
    }

    @Test
    void cappedSemanticsArePreservedInRoundTrip() {
        List<InspectionItemResult> items = List.of(
                item("CLUSTER", "PASS", "警告"),
                item("TOPIC", "FAIL", "严重"),
                item("GROUP", "PASS", "警告"),
                item("PERF", "PASS", "警告"));
        InspectionScorer.ScoreResult sc = InspectionScorer.evaluate(items);
        assertEquals(74, sc.score());
        assertTrue(sc.capped());

        InspectionReportResult original = InspectionReportResult.builder()
                .reportNo("INS-CAP").clusterName("c1")
                .score(sc.score()).grade("WARN").gradeName("警告")
                .totalItems(4).passedCount(3).failedCount(1).durationMs(12L).capped(sc.capped())
                .dimensions(sc.dimensions()).build();

        InspectionReport entity = InspectionReportMapper.toEntity(original, null, CREATED);
        assertEquals(Boolean.TRUE, entity.getCapped());
        assertEquals(74, entity.getScore());

        InspectionReportResult restored = InspectionReportMapper.toResult(
                entity, InspectionReportMapper.toItemResults(
                        InspectionReportMapper.toItemEntities(original, 1L)));
        assertTrue(restored.isCapped());
        assertEquals(74, restored.getScore());
        assertEquals("CLUSTER", restored.getDimensions().get(0).getCode());
        assertEquals("TOPIC", restored.getDimensions().get(1).getCode());
        assertEquals("FAIL", restored.getDimensions().get(1).getItems().get(0).getStatus());

        entity.setCapped(null);
        assertFalse(InspectionReportMapper.toResult(entity, List.of()).isCapped());
    }
}
