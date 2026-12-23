package cn.com.cintel.kafkamonitor.security;

import jakarta.servlet.http.HttpServletRequest;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** 纯单测：AuditSanitizer 的脱敏、截断与客户端 IP 取值策略（零 Spring 上下文）。 */
class AuditSanitizerTest {

    @Test
    void isSensitiveMatchesAllKeysAndSubstringsCaseInsensitively() {
        for (String key : AuditSanitizer.SENSITIVE_KEYS) {
            assertTrue(AuditSanitizer.isSensitive(key), key);
            assertTrue(AuditSanitizer.isSensitive("prefix" + key.toUpperCase() + "Suffix"), key);
        }
        assertEquals(7, AuditSanitizer.SENSITIVE_KEYS.size());
        assertTrue(AuditSanitizer.isSensitive("configs"));
        assertTrue(AuditSanitizer.isSensitive("MONKEY"));
        assertFalse(AuditSanitizer.isSensitive("topicName"));
        assertFalse(AuditSanitizer.isSensitive(""));
        assertFalse(AuditSanitizer.isSensitive(null));
    }

    @Test
    void truncateValueBoundaryAndOverflow() {
        String exact = "a".repeat(200);
        String over = "a".repeat(201);
        assertEquals(exact, AuditSanitizer.truncateValue(exact));
        assertEquals("a".repeat(200) + "...", AuditSanitizer.truncateValue(over));
        assertEquals("", AuditSanitizer.truncateValue(""));
    }

    @Test
    void truncateSummaryBoundaryAndOverflow() {
        String exact = "b".repeat(1500);
        String over = "b".repeat(1501);
        assertEquals(exact, AuditSanitizer.truncateSummary(exact));
        assertEquals(exact, AuditSanitizer.truncateSummary(over));
        assertEquals(1500, AuditSanitizer.truncateSummary(over).length());
    }

    @Test
    void summarizeFormatsNormalValuesAndMasksSensitive() {
        String s = AuditSanitizer.summarize(
                new String[]{"topicName", "userPassword", "apiToken"},
                new Object[]{"orders", "plain-secret-value", "abc"});
        assertEquals("topicName=orders, userPassword=***, apiToken=***", s);
    }

    @Test
    void summarizeSkipsNullBytesAndStreams() {
        String s = AuditSanitizer.summarize(
                new String[]{"a", "b", "c", "d"},
                new Object[]{null, new byte[]{1, 2}, new ByteArrayInputStream(new byte[]{1}), "ok"});
        assertEquals("d=ok", s);
    }

    @Test
    void summarizeFallsBackToArgIndexWhenNameMissing() {
        String s = AuditSanitizer.summarize(new String[0], new Object[]{"first", null, "third"});
        assertEquals("arg0=first, arg2=third", s);
        assertEquals("arg0=first", AuditSanitizer.summarize(null, new Object[]{"first"}));
    }

    @Test
    void summarizeTruncatesSingleValueAndWholeSummary() {
        String longValue = "x".repeat(201);
        assertEquals("name=" + "x".repeat(200) + "...",
                AuditSanitizer.summarize(new String[]{"name"}, new Object[]{longValue}));

        Object[] many = new Object[8];
        java.util.Arrays.fill(many, "z".repeat(200));
        StringBuilder expected = new StringBuilder();
        for (int i = 0; i < many.length; i++) {
            if (i > 0) expected.append(", ");
            expected.append(i == 0 ? "a" : "arg" + i).append('=').append("z".repeat(200));
        }
        assertTrue(expected.length() > 1500);
        assertEquals(expected.substring(0, 1500), AuditSanitizer.summarize(new String[]{"a"}, many));
    }

    @Test
    void clientIpHonoursFourHeaderOrderAndIgnoresUnknown() {
        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getHeader("X-Forwarded-For")).thenReturn("unknown");
        when(request.getHeader("X-Real-IP")).thenReturn("  10.0.0.1, 10.0.0.2  ");
        assertEquals("10.0.0.1", AuditSanitizer.clientIp(request));

        HttpServletRequest proxy = mock(HttpServletRequest.class);
        when(proxy.getHeader("Proxy-Client-IP")).thenReturn("  10.0.0.3 ");
        when(proxy.getHeader("WL-Proxy-Client-IP")).thenReturn("10.0.0.4");
        assertEquals("10.0.0.3", AuditSanitizer.clientIp(proxy));

        HttpServletRequest wl = mock(HttpServletRequest.class);
        when(wl.getHeader("WL-Proxy-Client-IP")).thenReturn("10.0.0.4");
        assertEquals("10.0.0.4", AuditSanitizer.clientIp(wl));
    }

    @Test
    void clientIpFallsBackToRemoteAddr() {
        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getHeader("X-Forwarded-For")).thenReturn("  ");
        when(request.getHeader("X-Real-IP")).thenReturn("UNKNOWN");
        when(request.getHeader("Proxy-Client-IP")).thenReturn("unknown");
        when(request.getHeader("WL-Proxy-Client-IP")).thenReturn("");
        when(request.getRemoteAddr()).thenReturn("127.0.0.1");
        assertEquals("127.0.0.1", AuditSanitizer.clientIp(request));
    }
}
