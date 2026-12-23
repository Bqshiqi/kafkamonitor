package cn.com.cintel.kafkamonitor.service.inspection;

import cn.com.cintel.kafkamonitor.dto.InspectionThreshold;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** InspectionThresholdCodec 纯单测：坏 JSON、非法 dir 归一、序列化与降级行为。 */
class InspectionThresholdCodecTest {

    @Test
    void parseValidJsonKeepsDirectionAndBoundaries() {
        InspectionThreshold t = InspectionThresholdCodec.parse(
                "{\"dir\":\"lower\",\"pass\":99.0,\"warn\":95.0,\"failEnabled\":false}");
        assertEquals(InspectionThreshold.DIR_LOWER, t.getDir());
        assertEquals(99.0, t.getPass());
        assertEquals(95.0, t.getWarn());
        assertFalse(t.isFailEnabled());
        assertEquals(InspectionStatus.PASS, t.evaluate(100.0));
        assertEquals(InspectionStatus.WARN, t.evaluate(50.0));

        InspectionThreshold none = InspectionThresholdCodec.parse("{\"dir\":\"none\"}");
        assertEquals(InspectionThreshold.DIR_NONE, none.getDir());
        assertEquals(InspectionStatus.PASS, none.evaluate(1.0));
        assertEquals(InspectionStatus.COLLECT_FAILED, none.evaluate(null));
    }

    @Test
    void illegalDirSilentlyNormalizesToUpper() {
        InspectionThreshold t = InspectionThresholdCodec.parse(
                "{\"dir\":\"sideways\",\"pass\":10.0,\"warn\":20.0,\"failEnabled\":false}");
        assertEquals(InspectionThreshold.DIR_UPPER, t.getDir());
        assertEquals(10.0, t.getPass());
        assertEquals(20.0, t.getWarn());
        assertFalse(t.isFailEnabled());
        assertEquals(InspectionStatus.PASS, t.evaluate(5.0));
        assertEquals(InspectionStatus.WARN, t.evaluate(30.0));

        InspectionThreshold direct = InspectionThresholdCodec.normalize(
                new InspectionThreshold("bogus", 1.0, 2.0, true));
        assertEquals(InspectionThreshold.DIR_UPPER, direct.getDir());
        assertEquals(InspectionThreshold.DIR_NONE, InspectionThresholdCodec.normalize(null).getDir());
    }

    @Test
    void badOrMissingJsonFallsBackToNoneAndReportsError() {
        List<String> errors = new ArrayList<>();
        InspectionThreshold bad = InspectionThresholdCodec.parse("{not-json", errors::add);
        assertEquals(InspectionThreshold.DIR_NONE, bad.getDir());
        assertNull(bad.getPass());
        assertEquals(1, errors.size());

        assertEquals(InspectionThreshold.DIR_NONE, InspectionThresholdCodec.parse(null).getDir());
        assertEquals(InspectionThreshold.DIR_NONE, InspectionThresholdCodec.parse("  ").getDir());
        assertEquals(InspectionThreshold.DIR_NONE, InspectionThresholdCodec.parse("null").getDir());
    }

    @Test
    void serializeRoundTripMatchesGsonShape() {
        InspectionThreshold t = InspectionThreshold.upper(50.0, 200.0, true);
        String json = InspectionThresholdCodec.serialize(t);
        assertNotNull(json);
        assertEquals("{\"dir\":\"upper\",\"pass\":50.0,\"warn\":200.0,\"failEnabled\":true}", json);
        assertEquals(t, InspectionThresholdCodec.parse(json));
        assertEquals(InspectionThresholdCodec.serialize(null), "null");
    }
}
