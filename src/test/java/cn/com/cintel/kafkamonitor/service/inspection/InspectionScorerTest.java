package cn.com.cintel.kafkamonitor.service.inspection;

import cn.com.cintel.kafkamonitor.dto.InspectionDimensionResult;
import cn.com.cintel.kafkamonitor.dto.InspectionItemResult;
import cn.com.cintel.kafkamonitor.service.inspection.InspectionScorer.ScoreResult;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static cn.com.cintel.kafkamonitor.service.inspection.InspectionStatus.COLLECT_FAILED;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionStatus.EMPTY_TEXT;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionStatus.FAIL;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionStatus.PASS;
import static cn.com.cintel.kafkamonitor.service.inspection.InspectionStatus.WARN;
import static org.junit.jupiter.api.Assertions.*;

/** 纯评分/展示策略测试：全健康、封顶、采集失败、评级边界、状态文案与风险筛选。 */
class InspectionScorerTest {

    @Test
    void allHealthyScores100WithFixedDimensionWeights() {
        List<InspectionItemResult> items = new ArrayList<>();
        for (String cat : List.of("CLUSTER", "TOPIC", "GROUP", "PERF")) {
            items.add(item(cat, PASS, "严重", "-", "正常"));
            items.add(item(cat, PASS, "警告", "建议", "正常"));
        }
        ScoreResult sc = InspectionScorer.evaluate(items);

        assertEquals(100, sc.score());
        assertFalse(sc.capped());
        assertEquals(8, sc.passedCount());
        assertEquals(0, sc.warnCount());
        assertEquals(0, sc.failedCount());
        assertEquals(0, sc.collectFailedCount());
        assertEquals("EXCELLENT", InspectionScorer.gradeCode(sc.score()));
        assertEquals("优秀", InspectionScorer.gradeName(sc.score()));
        assertEquals(List.of("CLUSTER", "TOPIC", "GROUP", "PERF"),
                sc.dimensions().stream().map(InspectionDimensionResult::getCode).collect(java.util.stream.Collectors.toList()));
        assertEquals(List.of(30, 20, 25, 25),
                sc.dimensions().stream().map(InspectionDimensionResult::getWeight).collect(java.util.stream.Collectors.toList()));
        assertTrue(sc.dimensions().stream().allMatch(d -> d.getScore() == 100));
    }

    @Test
    void criticalFailCapsWeighted90At74OnlyWhenAboveCap() {
        // 30*100 + 20*50 + 25*100 + 25*100 = 90（TOPIC 一 PASS 一严重 FAIL → 维度 50 分）
        List<InspectionItemResult> items = new ArrayList<>();
        items.add(item("CLUSTER", PASS, "警告", "-", "ok"));
        items.add(item("TOPIC", PASS, "严重", "-", "ok"));
        items.add(item("TOPIC", FAIL, "严重", "提高副本因子", "副本不足"));
        items.add(item("GROUP", PASS, "警告", "-", "ok"));
        items.add(item("PERF", PASS, "警告", "-", "ok"));

        ScoreResult sc = InspectionScorer.evaluate(items);
        assertEquals(90, InspectionScorer.weightedScore(sc.dimensions()));
        assertTrue(sc.capped());
        assertEquals(74, sc.score());
        assertEquals("WARN", InspectionScorer.gradeCode(74));
        assertEquals("警告", InspectionScorer.gradeName(74));
        assertEquals(4, sc.passedCount());
        assertEquals(1, sc.failedCount());
        assertEquals(50, sc.dimensions().get(1).getScore());

        // 原始分低于 74 时不触发封顶标记
        List<InspectionItemResult> low = List.of(item("CLUSTER", FAIL, "严重", "修复", "失败"));
        ScoreResult lowSc = InspectionScorer.evaluate(low);
        assertEquals(0, lowSc.score());
        assertFalse(lowSc.capped());
    }

    @Test
    void collectFailedIsExcludedFromScoringAndCountedSeparately() {
        List<InspectionItemResult> items = List.of(
                item("CLUSTER", PASS, "警告", "-", "ok"),
                item("CLUSTER", COLLECT_FAILED, "严重", null, "未获取到数据"),
                item("TOPIC", COLLECT_FAILED, "严重", null, "未获取到数据"));
        ScoreResult sc = InspectionScorer.evaluate(items);

        assertEquals(100, sc.score());
        assertFalse(sc.capped());
        assertEquals(1, sc.passedCount());
        assertEquals(2, sc.collectFailedCount());
        assertEquals(100, sc.dimensions().get(0).getScore());
        assertEquals(0, sc.dimensions().get(1).getScore());
        // 全为采集失败的维度不计入加权归一化
        assertEquals(100, InspectionScorer.weightedScore(List.of(
                dimension("CLUSTER", 100, 1, 0, 0),
                dimension("TOPIC", 0, 0, 0, 0))));
        assertEquals(0, InspectionScorer.weightedScore(List.of()));
    }

    @Test
    void gradeBoundariesMatchOriginalThresholds() {
        assertAll(
                () -> assertEquals("EXCELLENT", InspectionScorer.gradeCode(100)),
                () -> assertEquals("EXCELLENT", InspectionScorer.gradeCode(90)),
                () -> assertEquals("GOOD", InspectionScorer.gradeCode(89)),
                () -> assertEquals("GOOD", InspectionScorer.gradeCode(75)),
                () -> assertEquals("WARN", InspectionScorer.gradeCode(74)),
                () -> assertEquals("WARN", InspectionScorer.gradeCode(60)),
                () -> assertEquals("DANGER", InspectionScorer.gradeCode(59)),
                () -> assertEquals("DANGER", InspectionScorer.gradeCode(0)),
                () -> assertEquals("优秀", InspectionScorer.gradeName(90)),
                () -> assertEquals("良好", InspectionScorer.gradeName(75)),
                () -> assertEquals("警告", InspectionScorer.gradeName(60)),
                () -> assertEquals("危险", InspectionScorer.gradeName(59)));
    }

    @Test
    void statusTextAndMessageForCoverAllStatesAndNull() {
        assertEquals("通过", InspectionScorer.statusText(PASS));
        assertEquals("警告", InspectionScorer.statusText(WARN));
        assertEquals("失败", InspectionScorer.statusText(FAIL));
        assertEquals("采集失败", InspectionScorer.statusText(COLLECT_FAILED));
        assertEquals("-", InspectionScorer.statusText(null));
        assertEquals("采集失败", InspectionScorer.statusText("UNKNOWN"));
        assertEquals(EMPTY_TEXT, InspectionScorer.EMPTY_TEXT);

        assertEquals("通过文案", InspectionStatus.messageFor(PASS, "通过文案", "警告文案", "失败文案", "采集失败文案"));
        assertEquals("警告文案", InspectionStatus.messageFor(WARN, "通过文案", "警告文案", "失败文案", "采集失败文案"));
        assertEquals("失败文案", InspectionStatus.messageFor(FAIL, "通过文案", "警告文案", "失败文案", "采集失败文案"));
        assertEquals("采集失败文案", InspectionStatus.messageFor(COLLECT_FAILED, "通过文案", "警告文案", "失败文案", "采集失败文案"));
        assertEquals("-", InspectionStatus.messageFor(PASS, null, "警告文案", "失败文案", "采集失败文案"));
        assertEquals("-", InspectionStatus.orEmpty(null));
    }

    @Test
    void riskLinesKeepOnlyFailAndWarnWithExactTextAndSentinelFiltering() {
        List<InspectionDimensionResult> dims = List.of(
                InspectionDimensionResult.builder().code("CLUSTER").items(List.of(
                        item("CLUSTER", PASS, "严重", "-", "正常", "Broker 在线率"),
                        item("CLUSTER", COLLECT_FAILED, "严重", "检查", "未获取", "Broker 在线率"),
                        item("CLUSTER", FAIL, "严重", "检查离线 Broker", "存在 1 个离线 Broker", "Broker 在线率"))).build(),
                InspectionDimensionResult.builder().code("TOPIC").items(List.of(
                        item("TOPIC", WARN, "警告", EMPTY_TEXT, "存在副本不足", "副本不足分区数"),
                        item("TOPIC", WARN, "提示", " ", null, "内部 Topic 健康"),
                        item("TOPIC", FAIL, null, null, "消息", "副本异常"))).build());

        assertEquals(List.of(
                "[失败] [严重] Broker 在线率 —— 存在 1 个离线 Broker（建议：检查离线 Broker）",
                "[警告] [警告] 副本不足分区数 —— 存在副本不足",
                "[警告] [提示] 内部 Topic 健康",
                "[失败] [-] 副本异常 —— 消息"), InspectionScorer.riskLines(dims));
        assertFalse(InspectionScorer.hasSuggestion("-"));
        assertFalse(InspectionScorer.hasSuggestion(" "));
        assertFalse(InspectionScorer.hasSuggestion(null));
        assertTrue(InspectionScorer.hasSuggestion("检查"));
        assertTrue(InspectionScorer.riskLines(List.of()).isEmpty());
        assertTrue(InspectionScorer.riskLines(null).isEmpty());
    }

    private static InspectionItemResult item(String category, String status, String severity,
                                             String suggestion, String message) {
        return item(category, status, severity, suggestion, message, "巡检项");
    }

    private static InspectionItemResult item(String category, String status, String severity,
                                             String suggestion, String message, String name) {
        return InspectionItemResult.builder()
                .category(category).itemCode("CODE").itemName(name)
                .severity(severity).status(status).message(message).suggestion(suggestion)
                .build();
    }

    private static InspectionDimensionResult dimension(String code, int score,
                                                       int passed, int warn, int failed) {
        return InspectionDimensionResult.builder()
                .code(code).score(score).weight(25)
                .passedCount(passed).warnCount(warn).failedCount(failed)
                .collectFailedCount(0).items(List.of()).build();
    }
}
