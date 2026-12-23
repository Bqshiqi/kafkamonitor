package cn.com.cintel.kafkamonitor.service.alert;

import cn.com.cintel.kafkamonitor.service.alert.SilenceRequestCodec.SilenceRequest;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：缺省 60、非法/负数/超大 minutes、reason 边界；校验仍委托 AlertEventLifecycle。 */
class SilenceRequestCodecTest {

    @Test
    void defaultMinutesWhenBodyNullOrMissing() {
        assertEquals(new SilenceRequest(60L, null), SilenceRequestCodec.decode(null));
        assertEquals(new SilenceRequest(60L, null), SilenceRequestCodec.decode(Map.of()));
        assertEquals(new SilenceRequest(60L, null), SilenceRequestCodec.decode(Map.of("reason", "  ")));
        assertEquals(60L, SilenceRequestCodec.DEFAULT_MINUTES);
    }

    @Test
    void validMinutesAndWeakConversion() {
        assertEquals(new SilenceRequest(1L, null), SilenceRequestCodec.decode(Map.of("minutes", 1)));
        assertEquals(new SilenceRequest(10080L, null), SilenceRequestCodec.decode(Map.of("minutes", "10080")));
        assertEquals(new SilenceRequest(60L, null), SilenceRequestCodec.decode(Map.of("minutes", "  60  ")));
        assertEquals(new SilenceRequest(45L, null), SilenceRequestCodec.decode(Map.of("minutes", 45L)));
    }

    @Test
    void nonNumericMinutesFallbackToDefault() {
        for (Object bad : new Object[]{"abc", "  ", "60.5", 60.5, true, new Object()}) {
            assertEquals(new SilenceRequest(60L, null),
                    SilenceRequestCodec.decode(Map.of("minutes", bad)), "bad=" + bad);
        }
        assertEquals(new SilenceRequest(60L, "发版"),
                SilenceRequestCodec.decode(Map.of("minutes", "not-a-number", "reason", "发版")));
        Map<String, Object> nullMinutes = new HashMap<>();
        nullMinutes.put("minutes", null);
        assertEquals(new SilenceRequest(60L, null), SilenceRequestCodec.decode(nullMinutes));
    }

    @Test
    void negativeAndOversizedMinutesPassThroughToLifecycleValidation() {
        for (long minutes : new long[]{0L, -1L, -999L, 10081L, Long.MAX_VALUE, Long.MIN_VALUE}) {
            SilenceRequest request = SilenceRequestCodec.decode(Map.of("minutes", minutes));
            assertEquals(minutes, request.minutes());
            assertFalse(AlertEventLifecycle.isValidSilenceMinutes(request.minutes()));
        }
        assertTrue(AlertEventLifecycle.isValidSilenceMinutes(
                SilenceRequestCodec.decode(Map.of("minutes", 10080)).minutes()));
    }

    @Test
    void reasonBoundary() {
        assertEquals(new SilenceRequest(60L, "发版"),
                SilenceRequestCodec.decode(Map.of("minutes", 60, "reason", "  发版  ")));
        assertEquals(new SilenceRequest(60L, "123"),
                SilenceRequestCodec.decode(Map.of("reason", 123)));
        assertEquals(new SilenceRequest(60L, "true"),
                SilenceRequestCodec.decode(Map.of("reason", true)));
        assertNull(SilenceRequestCodec.decode(Map.of("reason", "\t \n")).reason());
        Map<String, Object> nullReason = new HashMap<>();
        nullReason.put("reason", null);
        assertNull(SilenceRequestCodec.decode(nullReason).reason());

        Map<String, Object> body = new HashMap<>();
        body.put("minutes", "30");
        body.put("reason", " 维护窗口 ");
        assertEquals(new SilenceRequest(30L, "维护窗口"), SilenceRequestCodec.decode(body));
    }
}
