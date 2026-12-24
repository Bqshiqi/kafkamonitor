package cn.com.cintel.kafkamonitor.service.admin;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 批量写执行与汇总骨架（ADR-0062）：纯 in-process / local-substitutable，仅依赖 Java 标准库。
 * Controller 只需提供行写入 lambda，由 executor 统一逐行执行、异常转消息、
 * success/fail/skipped 计数与响应 Map 装配；BatchPlanner 的纯计划行不动。
 */
public final class BatchWriteExecutor {

    private BatchWriteExecutor() {
    }

    /** 计划行契约：write 表示需执行写动作，skipped 区分跳过与失败，toMap 投影行表。 */
    public interface Row {
        boolean write();

        boolean skipped();

        Map<String, Object> toMap(Boolean success, String message);
    }

    @FunctionalInterface
    public interface WriteAction<R extends Row> {
        /** 执行单行写并返回成功消息；抛出的异常由 executor 转失败消息。 */
        String write(R row) throws Exception;
    }

    public record Summary(List<Map<String, Object>> results, int successCount, int failCount,
                          int skippedCount, Map<String, Object> data) {
    }

    /** 不输出 skippedCount 的汇总形状（批量删除）。 */
    public static <R extends Row> Summary execute(List<R> rows, WriteAction<R> action,
                                                  String defaultFailureMessage) {
        return execute(rows, action, defaultFailureMessage, false);
    }

    /** 输出 skippedCount 的汇总形状（批量扩分区）。 */
    public static <R extends Row> Summary execute(List<R> rows, WriteAction<R> action,
                                                  String defaultFailureMessage, boolean includeSkippedCount) {
        List<Map<String, Object>> results = new ArrayList<>();
        int successCount = 0;
        int failCount = 0;
        int skippedCount = 0;
        for (R row : rows) {
            if (!row.write()) {
                results.add(row.toMap(null, null));
                if (row.skipped()) {
                    skippedCount++;
                } else {
                    failCount++;
                }
                continue;
            }
            boolean success;
            String message;
            try {
                message = action.write(row);
                success = true;
                successCount++;
            } catch (Exception e) {
                success = false;
                message = e.getMessage() == null ? defaultFailureMessage : e.getMessage();
                failCount++;
            }
            results.add(row.toMap(success, message));
        }

        Map<String, Object> data = new HashMap<>();
        data.put("results", results);
        data.put("successCount", successCount);
        data.put("failCount", failCount);
        if (includeSkippedCount) {
            data.put("skippedCount", skippedCount);
        }
        return new Summary(results, successCount, failCount, skippedCount, data);
    }
}
