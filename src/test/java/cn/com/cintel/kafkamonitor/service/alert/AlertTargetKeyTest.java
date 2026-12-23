package cn.com.cintel.kafkamonitor.service.alert;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：目标键拼接格式与旧实现逐字节一致，含 null→"" 与静默前缀清理。 */
class AlertTargetKeyTest {

    @Test
    void aggKeyAndBreachKeyKeepLegacyFormat() {
        AlertTargetKey key = AlertTargetKey.of("7", "c1", "topic-a", "group-b");

        assertEquals("7", key.ruleId());
        assertEquals("c1", key.cluster());
        assertEquals("topic-a", key.topic());
        assertEquals("group-b", key.group());
        assertEquals("7|c1|topic-a|group-b", key.aggKey());
        assertEquals("7:c1:topic-a:group-b", key.breachKey());
    }

    @Test
    void nullFieldsNormalizeToEmptyString() {
        assertEquals("7|c1||", AlertTargetKey.of("7", "c1", null, null).aggKey());
        assertEquals("7:c1::", AlertTargetKey.of("7", "c1", null, null).breachKey());
        assertEquals("||topic-a|group-b", AlertTargetKey.of(null, null, "topic-a", "group-b").aggKey());
        assertEquals("::topic-a:group-b", AlertTargetKey.of(null, null, "topic-a", "group-b").breachKey());
        assertEquals("|||", AlertTargetKey.of(null, null, null, null).aggKey());
        assertEquals(":::", AlertTargetKey.of(null, null, null, null).breachKey());

        // 直接构造器同样规范化，避免绕过 of 产生 "null" 字面量
        assertEquals("7|c1||", new AlertTargetKey("7", "c1", null, null).aggKey());
        assertEquals("", new AlertTargetKey(null, null, null, null).ruleId());
    }

    @Test
    void silencePrefixMatchesBreachKeyRuleSegment() {
        assertEquals("7:", AlertTargetKey.silencePrefix("7"));
        assertEquals(":", AlertTargetKey.silencePrefix(null));
        assertEquals(":", AlertTargetKey.silencePrefix(""));

        String breachKey = AlertTargetKey.of("7", "c1", "t", "g").breachKey();
        assertTrue(breachKey.startsWith(AlertTargetKey.silencePrefix("7")));
        assertFalse(breachKey.startsWith(AlertTargetKey.silencePrefix("70")));
    }
}
