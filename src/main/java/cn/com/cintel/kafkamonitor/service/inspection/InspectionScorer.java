package cn.com.cintel.kafkamonitor.service.inspection;

import cn.com.cintel.kafkamonitor.dto.InspectionDimensionResult;
import cn.com.cintel.kafkamonitor.dto.InspectionItemResult;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import static cn.com.cintel.kafkamonitor.service.inspection.InspectionCatalog.CAT_CLUSTER;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionCatalog.CAT_GROUP;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionCatalog.CAT_PERF;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionCatalog.CAT_TOPIC;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionStatus.FAIL;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionStatus.PASS;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionStatus.WARN;

/**
 * 巡检评分与展示策略（纯静态、无 Spring/DB 依赖，只搬不改）。
 *
 * <p>严守 ADR-0012：单项 PASS=100 / WARN=60 / FAIL=0；COLLECT_FAILED 不计入得分；
 * 维度得分取可评分项平均分；仅可评分维度按固定权重（30/20/25/25）加权归一化；
 * 存在「严重」级 FAIL 时总分封顶 74；评级 ≥90/75/60 → EXCELLENT/GOOD/WARN/DANGER。
 */
public final class InspectionScorer {

    /** 与 InspectionStatus.EMPTY_TEXT 同源的「-」哨兵 */
    public static final String EMPTY_TEXT = InspectionStatus.EMPTY_TEXT;

    public static final String SEV_CRITICAL = "严重";

    /** 严重级失败项触发总分封顶值 */
    private static final int CAP_SCORE = 74;

    /** 维度定义：编码 / 名称 / 权重（系统固定值） */
    private record Dim(String code, String name, int weight) {}

    private static final List<Dim> DIMENSIONS = List.of(
            new Dim(CAT_CLUSTER, "集群与 Broker", 30),
            new Dim(CAT_TOPIC, "Topic 与副本", 20),
            new Dim(CAT_GROUP, "消费组与积压", 25),
            new Dim(CAT_PERF, "性能与稳定性", 25));

    /** 评分与计数结果（供 InspectionService.buildReport 组装报告）。 */
    public record ScoreResult(int score, boolean capped, int passedCount, int warnCount,
                              int failedCount, int collectFailedCount,
                              List<InspectionDimensionResult> dimensions) {}

    private InspectionScorer() {}

    /** 按维度聚合巡检项，计算维度得分与计数（采集失败项不计入得分）。 */
    public static List<InspectionDimensionResult> aggregateDimensions(List<InspectionItemResult> items) {
        List<InspectionDimensionResult> dims = new ArrayList<>();
        for (Dim d : DIMENSIONS) {
            List<InspectionItemResult> catItems = items.stream()
                    .filter(i -> d.code().equals(i.getCategory()))
                    .collect(Collectors.toList());
            if (catItems.isEmpty()) continue;

            int passed = 0, warn = 0, failed = 0, collectFailed = 0, sum = 0, scorable = 0;
            for (InspectionItemResult i : catItems) {
                switch (i.getStatus()) {
                    case PASS -> { passed++; sum += 100; scorable++; }
                    case WARN -> { warn++; sum += 60; scorable++; }
                    case FAIL -> { failed++; scorable++; }
                    default -> collectFailed++;
                }
            }
            int dimScore = scorable > 0 ? (int) Math.round(sum * 1.0 / scorable) : 0;
            dims.add(InspectionDimensionResult.builder()
                    .code(d.code()).name(d.name()).weight(d.weight())
                    .score(dimScore).grade(gradeCode(dimScore))
                    .totalItems(catItems.size())
                    .passedCount(passed).warnCount(warn).failedCount(failed).collectFailedCount(collectFailed)
                    .items(catItems)
                    .build());
        }
        return dims;
    }

    /** 仅可评分维度按权重加权归一化。 */
    public static int weightedScore(List<InspectionDimensionResult> dims) {
        double weightedSum = 0, weightSum = 0;
        for (InspectionDimensionResult d : dims) {
            boolean scorable = (d.getPassedCount() + d.getWarnCount() + d.getFailedCount()) > 0;
            if (!scorable) continue;
            weightedSum += d.getScore() * (double) d.getWeight();
            weightSum += d.getWeight();
        }
        return weightSum > 0 ? (int) Math.round(weightedSum / weightSum) : 0;
    }

    /** 总分、封顶标记与四态计数（原 buildReport 评分部分）。 */
    public static ScoreResult evaluate(List<InspectionItemResult> items) {
        List<InspectionDimensionResult> dims = aggregateDimensions(items);
        int score = weightedScore(dims);

        boolean capped = false;
        boolean criticalFail = items.stream()
                .anyMatch(i -> SEV_CRITICAL.equals(i.getSeverity()) && FAIL.equals(i.getStatus()));
        if (criticalFail && score > CAP_SCORE) {
            score = CAP_SCORE;
            capped = true;
        }

        int passedCount = (int) items.stream().filter(i -> PASS.equals(i.getStatus())).count();
        int warnCount = (int) items.stream().filter(i -> WARN.equals(i.getStatus())).count();
        int failedCount = (int) items.stream().filter(i -> FAIL.equals(i.getStatus())).count();
        int collectFailedCount = items.size() - passedCount - warnCount - failedCount;
        return new ScoreResult(score, capped, passedCount, warnCount, failedCount, collectFailedCount, dims);
    }

    /** 维度名称（未知编码原样返回）。 */
    public static String dimName(String code) {
        for (Dim d : DIMENSIONS) {
            if (d.code().equals(code)) return d.name();
        }
        return code;
    }

    public static String gradeCode(int score) {
        if (score >= 90) return "EXCELLENT";
        if (score >= 75) return "GOOD";
        if (score >= 60) return "WARN";
        return "DANGER";
    }

    public static String gradeName(int score) {
        if (score >= 90) return "优秀";
        if (score >= 75) return "良好";
        if (score >= 60) return "警告";
        return "危险";
    }

    public static String statusText(String status) {
        return InspectionStatus.statusText(status);
    }

    /** 是否存在有效处置建议（过滤 "-" 哨兵、null 与空白）。 */
    public static boolean hasSuggestion(String suggestion) {
        return suggestion != null && !EMPTY_TEXT.equals(suggestion) && !suggestion.isBlank();
    }

    /**
     * 风险项文案行（仅 FAIL/WARN，保持维度与明细原顺序；文案与 PDF 风险节一致）。
     */
    public static List<String> riskLines(List<InspectionDimensionResult> dimensions) {
        List<String> lines = new ArrayList<>();
        if (dimensions == null) return lines;
        for (InspectionDimensionResult d : dimensions) {
            if (d.getItems() == null) continue;
            for (InspectionItemResult i : d.getItems()) {
                if (!FAIL.equals(i.getStatus()) && !WARN.equals(i.getStatus())) continue;
                StringBuilder sb = new StringBuilder();
                sb.append("[").append(FAIL.equals(i.getStatus()) ? "失败" : "警告").append("] ")
                        .append("[").append(InspectionStatus.orEmpty(i.getSeverity())).append("] ")
                        .append(InspectionStatus.orEmpty(i.getItemName()));
                if (i.getMessage() != null && !i.getMessage().isBlank()) {
                    sb.append(" —— ").append(i.getMessage());
                }
                if (hasSuggestion(i.getSuggestion())) {
                    sb.append("（建议：").append(i.getSuggestion()).append("）");
                }
                lines.add(sb.toString());
            }
        }
        return lines;
    }
}
