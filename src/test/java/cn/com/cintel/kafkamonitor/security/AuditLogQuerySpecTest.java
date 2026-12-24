package cn.com.cintel.kafkamonitor.security;

import cn.com.cintel.kafkamonitor.entity.AuditLog;
import cn.com.cintel.kafkamonitor.service.admin.BatchPlanner;
import jakarta.persistence.criteria.CriteriaBuilder;
import jakarta.persistence.criteria.CriteriaQuery;
import jakarta.persistence.criteria.Path;
import jakarta.persistence.criteria.Predicate;
import jakarta.persistence.criteria.Root;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/** 纯单测：时间边界解析、分页钳制、DB 条件与 CSV 行格式化（零 Spring 上下文）。 */
class AuditLogQuerySpecTest {

    @Test
    void parseStartAndParseEndHandleDateAndDateTimeForms() {
        assertNull(AuditLogQuerySpec.parseStart(null));
        assertNull(AuditLogQuerySpec.parseStart("  "));
        assertNull(AuditLogQuerySpec.parseStart("not-a-date"));
        assertNull(AuditLogQuerySpec.parseStart("2026-13-40"));
        assertEquals(LocalDateTime.of(2026, 12, 24, 0, 0, 0), AuditLogQuerySpec.parseStart("2026-12-24"));
        assertEquals(LocalDateTime.of(2026, 12, 24, 10, 20, 30),
                AuditLogQuerySpec.parseStart("2026-12-24 10:20:30"));
        assertEquals(LocalDateTime.of(2026, 12, 24, 10, 20, 30),
                AuditLogQuerySpec.parseStart("2026-12-24T10:20:30"));

        assertNull(AuditLogQuerySpec.parseEnd(null));
        assertNull(AuditLogQuerySpec.parseEnd("   "));
        assertNull(AuditLogQuerySpec.parseEnd("bad"));
        assertEquals(LocalDateTime.of(2026, 12, 24, 23, 59, 59), AuditLogQuerySpec.parseEnd("2026-12-24"));
        assertEquals(LocalDateTime.of(2026, 12, 24, 10, 20, 30),
                AuditLogQuerySpec.parseEnd("2026-12-24 10:20:30"));
    }

    @Test
    void clampPageAndLimitsPreserveOriginalBounds() {
        assertEquals(0, AuditLogQuerySpec.clampPage(-5));
        assertEquals(0, AuditLogQuerySpec.clampPage(0));
        assertEquals(3, AuditLogQuerySpec.clampPage(3));

        assertEquals(1, AuditLogQuerySpec.clampLimit(-1));
        assertEquals(1, AuditLogQuerySpec.clampLimit(0));
        assertEquals(30, AuditLogQuerySpec.clampLimit(30));
        assertEquals(200, AuditLogQuerySpec.clampLimit(200));
        assertEquals(200, AuditLogQuerySpec.clampLimit(201));

        assertEquals(1, AuditLogQuerySpec.clampExportLimit(0));
        assertEquals(5000, AuditLogQuerySpec.clampExportLimit(5000));
        assertEquals(20000, AuditLogQuerySpec.clampExportLimit(20000));
        assertEquals(20000, AuditLogQuerySpec.clampExportLimit(99999));
    }

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    void buildSpecComposesEqualitiesAndTimeBoundsInOrder() {
        Root<AuditLog> root = mock(Root.class);
        CriteriaQuery<?> query = mock(CriteriaQuery.class);
        CriteriaBuilder cb = mock(CriteriaBuilder.class);
        Path<String> usernamePath = mock(Path.class);
        Path<String> actionPath = mock(Path.class);
        Path<String> clusterPath = mock(Path.class);
        Path<String> resultPath = mock(Path.class);
        Path<LocalDateTime> createdAtPath = mock(Path.class);
        when(root.get("username")).thenReturn((Path) usernamePath);
        when(root.get("action")).thenReturn((Path) actionPath);
        when(root.get("clusterName")).thenReturn((Path) clusterPath);
        when(root.get("result")).thenReturn((Path) resultPath);
        when(root.get("createdAt")).thenReturn((Path) createdAtPath);

        Predicate p1 = mock(Predicate.class);
        Predicate p2 = mock(Predicate.class);
        Predicate p3 = mock(Predicate.class);
        Predicate p4 = mock(Predicate.class);
        Predicate p5 = mock(Predicate.class);
        Predicate p6 = mock(Predicate.class);
        when(cb.equal(usernamePath, "alice")).thenReturn(p1);
        when(cb.equal(actionPath, "TOPIC_DELETE")).thenReturn(p2);
        when(cb.equal(clusterPath, "demo")).thenReturn(p3);
        when(cb.equal(resultPath, "FAIL")).thenReturn(p4);
        when(cb.greaterThanOrEqualTo(createdAtPath, LocalDateTime.of(2026, 12, 1, 0, 0))).thenReturn(p5);
        when(cb.lessThanOrEqualTo(createdAtPath, LocalDateTime.of(2026, 12, 24, 23, 59, 59))).thenReturn(p6);
        Predicate combined = mock(Predicate.class);
        when(cb.and(any(Predicate[].class))).thenReturn(combined);

        Predicate actual = AuditLogQuerySpec.buildSpec(
                "alice", "TOPIC_DELETE", "demo", "FAIL", "2026-12-01", "2026-12-24")
                .toPredicate(root, query, cb);

        assertSame(combined, actual);
        ArgumentCaptor<Predicate[]> captor = ArgumentCaptor.forClass(Predicate[].class);
        verify(cb).and(captor.capture());
        assertArrayEquals(new Predicate[]{p1, p2, p3, p4, p5, p6}, captor.getValue());
        verify(cb, never()).conjunction();
    }

    @Test
    @SuppressWarnings("rawtypes")
    void buildSpecFallsBackToConjunctionWhenNoValidFilters() {
        Root<AuditLog> root = mock(Root.class);
        CriteriaQuery<?> query = mock(CriteriaQuery.class);
        CriteriaBuilder cb = mock(CriteriaBuilder.class);
        Predicate all = mock(Predicate.class);
        when(cb.conjunction()).thenReturn(all);

        Predicate actual = AuditLogQuerySpec.buildSpec(null, "  ", "", "\t", "bad-from", "")
                .toPredicate(root, query, cb);

        assertSame(all, actual);
        verify(cb, never()).and(any(Predicate[].class));
        verify(root, never()).get(anyString());
    }

    @Test
    void csvEscapingMatchesOriginalAndRecordsNewlineDivergence() {
        assertEquals("", AuditLogQuerySpec.csv(null));
        assertEquals("plain", AuditLogQuerySpec.csv("plain"));
        assertEquals("\"a,b\"", AuditLogQuerySpec.csv("a,b"));
        assertEquals("\"a\"\"b\"", AuditLogQuerySpec.csv("a\"b"));
        assertEquals("a  b", AuditLogQuerySpec.csv("a\r\nb"));
        // 与 BatchPlanner.escapeCsv 的换行/BOM 分歧仅记录，不统一
        assertNotEquals(BatchPlanner.escapeCsv("a\nb"), AuditLogQuerySpec.csv("a\nb"));
    }

    @Test
    void csvRowPreservesColumnOrderAndByteFormat() {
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

        assertEquals("2026-12-24 11:30:05,alice,TOPIC_DELETE,TOPIC,orders,demo,SUCCESS,\"a,b c\",127.0.0.1,UA/1.0",
                AuditLogQuerySpec.csvRow(a));

        AuditLog empty = AuditLog.builder().result(null).build();
        assertEquals(",,,,,,,,,", AuditLogQuerySpec.csvRow(empty));
    }
}
