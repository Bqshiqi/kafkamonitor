package cn.com.cintel.kafkamonitor.service.inspection;

import cn.com.cintel.kafkamonitor.dto.InspectionDimensionResult;
import cn.com.cintel.kafkamonitor.dto.InspectionItemResult;
import cn.com.cintel.kafkamonitor.dto.InspectionReportResult;
import cn.com.cintel.kafkamonitor.dto.InspectionReportSummary;
import cn.com.cintel.kafkamonitor.entity.InspectionItem;
import cn.com.cintel.kafkamonitor.entity.InspectionReport;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 巡检报告 DTO ↔ Entity 往返映射（纯 Java，无 Spring / DB 依赖，仅搬不改）。
 *
 * <p>收口 {@code nvl(Integer)}、{@code durationMs} 与 {@code Boolean.TRUE.equals(capped)}
 * 等 null 归一；DB/HTTP 契约与字段语义与迁移前完全一致。
 */
public final class InspectionReportMapper {

    private InspectionReportMapper() {}

    /** 报告结果 DTO → 主表实体（createdBy / createdAt 由调用方传入，时间由 Clock 决定） */
    public static InspectionReport toEntity(InspectionReportResult r, String createdBy, LocalDateTime createdAt) {
        return InspectionReport.builder()
                .reportNo(r.getReportNo())
                .clusterName(r.getClusterName())
                .score(r.getScore())
                .grade(r.getGrade())
                .gradeName(r.getGradeName())
                .totalItems(r.getTotalItems())
                .passedCount(r.getPassedCount())
                .warnCount(r.getWarnCount())
                .failedCount(r.getFailedCount())
                .collectFailedCount(r.getCollectFailedCount())
                .triggerType(r.getTriggerType())
                .rangeType(r.getRangeType())
                .capped(r.isCapped())
                .durationMs(r.getDurationMs())
                .startTime(r.getStartTime())
                .endTime(r.getEndTime())
                .createdBy(createdBy)
                .createdAt(createdAt)
                .build();
    }

    /** 报告结果 DTO 的维度明细 → 明细实体列表（null 维度 / null 明细跳过） */
    public static List<InspectionItem> toItemEntities(InspectionReportResult r, Long reportId) {
        List<InspectionItem> rows = new ArrayList<>();
        if (r.getDimensions() != null) {
            for (InspectionDimensionResult d : r.getDimensions()) {
                if (d.getItems() == null) continue;
                for (InspectionItemResult i : d.getItems()) {
                    rows.add(InspectionItem.builder()
                            .reportId(reportId)
                            .category(i.getCategory())
                            .categoryName(i.getCategoryName())
                            .itemCode(i.getItemCode())
                            .itemName(i.getItemName())
                            .status(i.getStatus())
                            .metricValue(i.getMetricValue())
                            .threshold(i.getThreshold())
                            .severity(i.getSeverity())
                            .message(i.getMessage())
                            .suggestion(i.getSuggestion())
                            .build());
                }
            }
        }
        return rows;
    }

    /** 明细实体列表 → 明细结果 DTO 列表 */
    public static List<InspectionItemResult> toItemResults(List<InspectionItem> rows) {
        if (rows == null) return Collections.emptyList();
        List<InspectionItemResult> out = new ArrayList<>(rows.size());
        for (InspectionItem i : rows) {
            out.add(InspectionItemResult.builder()
                    .category(i.getCategory())
                    .categoryName(i.getCategoryName())
                    .itemCode(i.getItemCode())
                    .itemName(i.getItemName())
                    .status(i.getStatus())
                    .metricValue(i.getMetricValue())
                    .threshold(i.getThreshold())
                    .severity(i.getSeverity())
                    .message(i.getMessage())
                    .suggestion(i.getSuggestion())
                    .build());
        }
        return out;
    }

    /** 主表实体 + 明细结果 → 完整报告结果 DTO（重建维度与明细） */
    public static InspectionReportResult toResult(InspectionReport r, List<InspectionItemResult> items) {
        return InspectionReportResult.builder()
                .id(r.getId())
                .reportNo(r.getReportNo())
                .clusterName(r.getClusterName())
                .score(nvl(r.getScore()))
                .grade(r.getGrade())
                .gradeName(r.getGradeName())
                .totalItems(nvl(r.getTotalItems()))
                .passedCount(nvl(r.getPassedCount()))
                .warnCount(nvl(r.getWarnCount()))
                .failedCount(nvl(r.getFailedCount()))
                .collectFailedCount(nvl(r.getCollectFailedCount()))
                .triggerType(r.getTriggerType())
                .rangeType(r.getRangeType())
                .startTime(r.getStartTime())
                .endTime(r.getEndTime())
                .durationMs(r.getDurationMs() == null ? 0L : r.getDurationMs())
                .capped(Boolean.TRUE.equals(r.getCapped()))
                .dimensions(InspectionScorer.aggregateDimensions(items))
                .build();
    }

    /** 主表实体 → 列表摘要 DTO */
    public static InspectionReportSummary toSummary(InspectionReport r) {
        return InspectionReportSummary.builder()
                .id(r.getId())
                .reportNo(r.getReportNo())
                .clusterName(r.getClusterName())
                .score(nvl(r.getScore()))
                .grade(r.getGrade())
                .gradeName(r.getGradeName())
                .totalItems(nvl(r.getTotalItems()))
                .passedCount(nvl(r.getPassedCount()))
                .warnCount(nvl(r.getWarnCount()))
                .failedCount(nvl(r.getFailedCount()))
                .collectFailedCount(nvl(r.getCollectFailedCount()))
                .triggerType(r.getTriggerType())
                .createdAt(r.getCreatedAt())
                .build();
    }

    private static int nvl(Integer v) {
        return v == null ? 0 : v;
    }
}
