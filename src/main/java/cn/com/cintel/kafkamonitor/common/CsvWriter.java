package cn.com.cintel.kafkamonitor.common;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * CSV 字节格式显式策略化 seam（ADR-0078）：两套历史格式各自独立，绝不合并。
 *
 * <p>纯 Java，仅依赖标准库与通用 Map：
 * <ul>
 *   <li>{@link Policy#AUDIT_LOG}：UTF-8 BOM、{@code \n} 行尾、CR/LF 折叠为空格、固定 10 列表头；</li>
 *   <li>{@link Policy#EXPORT}：无 BOM、{@code \r\n} 行尾、含换行/逗号/引号时整体加引号、首行 keySet 作表头。</li>
 * </ul>
 */
public final class CsvWriter {

    /** 审计日志导出的固定表头（不含 BOM 与行尾） */
    public static final String AUDIT_LOG_HEADER =
            "时间,用户,动作,资源类型,资源标识,集群,结果,详情,IP,User-Agent";

    public enum Policy {
        /** 审计日志 CSV：BOM + \n + CR/LF 转空格 */
        AUDIT_LOG("\ufeff", "\n", true),
        /** 通用导出 CSV：无 BOM + \r\n + 引号包裹 */
        EXPORT("", "\r\n", false);

        private final String bom;
        private final String lineEnding;
        private final boolean foldNewlinesToSpace;

        Policy(String bom, String lineEnding, boolean foldNewlinesToSpace) {
            this.bom = bom;
            this.lineEnding = lineEnding;
            this.foldNewlinesToSpace = foldNewlinesToSpace;
        }
    }

    private CsvWriter() {
    }

    /** 按 policy 转义单个单元格；null 视为空串。 */
    public static String escape(Policy policy, String value) {
        if (value == null) return "";
        String v = policy.foldNewlinesToSpace
                ? value.replace("\r", " ").replace("\n", " ")
                : value;
        if (v.contains(",") || v.contains("\"") || v.contains("\r") || v.contains("\n")) {
            return "\"" + v.replace("\"", "\"\"") + "\"";
        }
        return v;
    }

    /** 按 policy 将一组原始单元格拼成一行（不含行尾）。 */
    public static String row(Policy policy, String... cells) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < cells.length; i++) {
            if (i > 0) sb.append(',');
            sb.append(escape(policy, cells[i]));
        }
        return sb.toString();
    }

    /** 审计日志 CSV 全文：BOM + 固定表头 + 逐行（\n 行尾）。 */
    public static String auditLogCsv(List<String[]> rows) {
        StringBuilder sb = new StringBuilder();
        sb.append(Policy.AUDIT_LOG.bom)
                .append(AUDIT_LOG_HEADER)
                .append(Policy.AUDIT_LOG.lineEnding);
        for (String[] cells : rows) {
            sb.append(row(Policy.AUDIT_LOG, cells)).append(Policy.AUDIT_LOG.lineEnding);
        }
        return sb.toString();
    }

    /** 表格 CSV 全文：首行 keySet 作表头，空列表返回「无数据\r\n」。 */
    public static String tabularCsv(List<Map<String, Object>> data) {
        if (data.isEmpty()) {
            return "无数据" + Policy.EXPORT.lineEnding;
        }
        StringBuilder sb = new StringBuilder();
        List<String> headers = new ArrayList<>(data.get(0).keySet());
        sb.append(String.join(",", headers)).append(Policy.EXPORT.lineEnding);
        for (Map<String, Object> row : data) {
            List<String> cells = new ArrayList<>();
            for (String h : headers) {
                Object v = row.get(h);
                cells.add(escape(Policy.EXPORT, v == null ? "" : v.toString()));
            }
            sb.append(String.join(",", cells)).append(Policy.EXPORT.lineEnding);
        }
        return sb.toString();
    }
}
