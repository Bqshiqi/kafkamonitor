package cn.com.cintel.kafkamonitor.common;

import cn.com.cintel.kafkamonitor.entity.AuditLog;
import cn.com.cintel.kafkamonitor.security.AuditLogQuerySpec;
import cn.com.cintel.kafkamonitor.service.admin.BatchPlanner;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：两套 CSV policy 字节格式逐字保真且绝不合并（ADR-0078）。 */
class CsvWriterTest {

    @Test
    void auditLogPolicyPreservesBomLfSpaceFoldingAndQuoting() {
        assertEquals("", CsvWriter.escape(CsvWriter.Policy.AUDIT_LOG, null));
        assertEquals("plain", CsvWriter.escape(CsvWriter.Policy.AUDIT_LOG, "plain"));
        assertEquals("\"a,b\"", CsvWriter.escape(CsvWriter.Policy.AUDIT_LOG, "a,b"));
        assertEquals("\"a\"\"b\"", CsvWriter.escape(CsvWriter.Policy.AUDIT_LOG, "a\"b"));
        assertEquals("a  b", CsvWriter.escape(CsvWriter.Policy.AUDIT_LOG, "a\r\nb"));
        assertEquals("\"a, b  c\"", CsvWriter.escape(CsvWriter.Policy.AUDIT_LOG, "a, b\r\nc"));
        assertEquals("\"a\r\nb\"", CsvWriter.escape(CsvWriter.Policy.EXPORT, "a\r\nb"));
        assertNotEquals(
                CsvWriter.escape(CsvWriter.Policy.EXPORT, "a\nb"),
                CsvWriter.escape(CsvWriter.Policy.AUDIT_LOG, "a\nb"));
    }

    @Test
    void auditLogCsvMatchesOriginalAuditLogControllerBytes() {
        AuditLog a = AuditLog.builder()
                .createdAt(LocalDateTime.of(2026, 12, 24, 11, 30, 5))
                .username("alice")
                .action("TOPIC_DELETE")
                .resourceType("TOPIC")
                .resourceKey("orders")
                .clusterName("demo")
                .result("SUCCESS")
                .detail("a,b\nc")
                .clientIp("127.0.0.1")
                .userAgent("UA/1.0")
                .build();

        String actual = CsvWriter.auditLogCsv(List.<String[]>of(AuditLogQuerySpec.csvFields(a)));
        String expected = "\ufeff"
                + "时间,用户,动作,资源类型,资源标识,集群,结果,详情,IP,User-Agent\n"
                + "2026-12-24 11:30:05,alice,TOPIC_DELETE,TOPIC,orders,demo,SUCCESS,\"a,b c\",127.0.0.1,UA/1.0\n";
        assertEquals(expected, actual);
        assertEquals('\ufeff', actual.charAt(0));
        assertFalse(actual.contains("\r\n"));
        assertEquals(expected, "\ufeff" + CsvWriter.AUDIT_LOG_HEADER + "\n"
                + CsvWriter.row(CsvWriter.Policy.AUDIT_LOG, AuditLogQuerySpec.csvFields(a)) + "\n");
        assertEquals(AuditLogQuerySpec.csvRow(a),
                CsvWriter.row(CsvWriter.Policy.AUDIT_LOG, AuditLogQuerySpec.csvFields(a)));
        assertEquals("\ufeff" + CsvWriter.AUDIT_LOG_HEADER + "\n", CsvWriter.auditLogCsv(List.of()));
    }

    @Test
    void exportPolicyPreservesCrLfQuotingAndNoBom() {
        assertEquals("无数据\r\n", CsvWriter.tabularCsv(List.of()));

        Map<String, Object> row1 = new LinkedHashMap<>();
        row1.put("a", "x,y");
        row1.put("b", "say \"hi\"");
        row1.put("c", "line1\nline2");
        row1.put("d", null);
        Map<String, Object> row2 = new LinkedHashMap<>();
        row2.put("a", "plain");
        row2.put("b", 7);
        row2.put("c", "z");
        row2.put("d", "");

        String expected = "a,b,c,d\r\n\"x,y\",\"say \"\"hi\"\"\",\"line1\nline2\",\r\nplain,7,z,\r\n";
        assertEquals(expected, CsvWriter.tabularCsv(List.of(row1, row2)));
        assertEquals(expected, BatchPlanner.toCsv(List.of(row1, row2)));
        assertEquals("\"a,b\"", BatchPlanner.escapeCsv("a,b"));
        assertEquals("plain", BatchPlanner.escapeCsv("plain"));
        assertFalse(expected.startsWith("\ufeff"));
    }
}
