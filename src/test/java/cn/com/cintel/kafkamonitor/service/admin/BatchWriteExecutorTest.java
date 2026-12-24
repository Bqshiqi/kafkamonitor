package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.service.admin.BatchWriteExecutor.Row;
import cn.com.cintel.kafkamonitor.service.admin.BatchWriteExecutor.Summary;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：注入假写动作，不启动 Spring，不触碰 Admin / DB。 */
class BatchWriteExecutorTest {

    private record FakeRow(String topic, boolean write, boolean skipped,
                           boolean includeSkipped, String skipMessage) implements Row {
        private FakeRow(String topic, boolean write, boolean skipped, boolean includeSkipped) {
            this(topic, write, skipped, includeSkipped, null);
        }

        @Override
        public boolean write() {
            return write;
        }

        @Override
        public boolean skipped() {
            return skipped;
        }

        @Override
        public Map<String, Object> toMap(Boolean success, String message) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("topic", topic);
            row.put("success", !write ? Boolean.FALSE : Boolean.TRUE.equals(success));
            if (!write && includeSkipped && skipped) {
                row.put("skipped", true);
            }
            row.put("message", !write ? skipMessage : message);
            return row;
        }
    }

    @Test
    void allSuccessAssemblesResponseShape() {
        List<FakeRow> rows = List.of(
                new FakeRow("a", true, false, true),
                new FakeRow("b", true, false, true));
        Summary summary = BatchWriteExecutor.execute(rows, r -> "已删除:" + r.topic(), "删除失败");

        assertEquals(2, summary.successCount());
        assertEquals(0, summary.failCount());
        assertEquals(0, summary.skippedCount());
        assertEquals(Set.of("results", "successCount", "failCount"), summary.data().keySet());
        assertEquals(2, summary.data().get("successCount"));
        assertEquals(0, summary.data().get("failCount"));
        assertEquals("已删除:a", summary.results().get(0).get("message"));
        assertEquals("已删除:b", summary.results().get(1).get("message"));
    }

    @Test
    void partialFailureConvertsExceptionToMessageAndUsesFallback() {
        List<FakeRow> rows = List.of(
                new FakeRow("a", true, false, true),
                new FakeRow("b", true, false, true),
                new FakeRow("c", true, false, true));
        Summary summary = BatchWriteExecutor.execute(rows, r -> {
            if ("b".equals(r.topic())) throw new RuntimeException("broker down");
            if ("c".equals(r.topic())) throw new RuntimeException();
            return "已删除";
        }, "删除失败");

        assertEquals(1, summary.successCount());
        assertEquals(2, summary.failCount());
        assertEquals("已删除", summary.results().get(0).get("message"));
        assertEquals(true, summary.results().get(0).get("success"));
        assertEquals("broker down", summary.results().get(1).get("message"));
        assertEquals(false, summary.results().get(1).get("success"));
        assertEquals("删除失败", summary.results().get(2).get("message"));
    }

    @Test
    void skippedNonWriteRowCountsAsSkippedWhenEnabled() {
        List<FakeRow> rows = List.of(
                new FakeRow("__internal", false, true, true),
                new FakeRow("missing", false, false, true),
                new FakeRow("ok", true, false, true));
        Summary summary = BatchWriteExecutor.execute(rows, r -> "3 → 6", "扩分区失败", true);

        assertEquals(1, summary.successCount());
        assertEquals(1, summary.failCount());
        assertEquals(1, summary.skippedCount());
        assertEquals(Set.of("results", "successCount", "failCount", "skippedCount"), summary.data().keySet());
        assertEquals(1, summary.data().get("skippedCount"));
        assertEquals(false, summary.results().get(0).get("success"));
        assertEquals(true, summary.results().get(0).get("skipped"));
        assertNull(summary.results().get(0).get("message"));
        assertEquals(false, summary.results().get(1).get("success"));
        assertFalse(summary.results().get(1).containsKey("skipped"));
        assertEquals("3 → 6", summary.results().get(2).get("message"));
    }

    @Test
    void internalTopicWithoutSkippedFlagCountsAsFailureForDelete() {
        List<FakeRow> rows = List.of(
                new FakeRow("__consumer_offsets", false, false, false, "内部 Topic 不允许删除"),
                new FakeRow("orders", true, false, false));
        Summary summary = BatchWriteExecutor.execute(rows, r -> "已删除", "删除失败");

        assertEquals(1, summary.successCount());
        assertEquals(1, summary.failCount());
        assertEquals(0, summary.skippedCount());
        assertFalse(summary.data().containsKey("skippedCount"));
        assertEquals("内部 Topic 不允许删除", summary.results().get(0).get("message"));
        assertEquals(false, summary.results().get(0).get("success"));
        assertEquals("已删除", summary.results().get(1).get("message"));
    }
}
