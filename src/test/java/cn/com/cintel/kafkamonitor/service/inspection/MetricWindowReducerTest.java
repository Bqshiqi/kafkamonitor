package cn.com.cintel.kafkamonitor.service.inspection;

import cn.com.cintel.kafkamonitor.service.inspection.InspectionMetricWindow.Sample;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** MetricWindowReducer 纯单测：窗口归约、空窗/0 值/缺失判别。 */
class MetricWindowReducerTest {

    private static Sample s(String key, Double value) {
        return new Sample(key, value);
    }

    @Test
    void maxByKeyDistinguishesNoDataFromZeroValue() {
        assertNull(MetricWindowReducer.maxByKey(null));
        assertNull(MetricWindowReducer.maxByKey(List.of()));

        Map<String, Double> withZero = MetricWindowReducer.maxByKey(List.of(
                s("a", null), s("a", 0.0), s("b", 3.5), s("b", 2.0), s(null, 99.0)));
        assertEquals(2, withZero.size());
        assertEquals(0.0, withZero.get("a"));
        assertEquals(3.5, withZero.get("b"));
        assertFalse(withZero.containsKey(null));
    }

    @Test
    void distinctActiveKeysCountsOnlyPositiveNamedKeys() {
        assertEquals(0, MetricWindowReducer.distinctActiveKeys(null));
        assertEquals(0, MetricWindowReducer.distinctActiveKeys(List.of()));
        assertEquals(2, MetricWindowReducer.distinctActiveKeys(List.of(
                s("g1", 1.0), s("g1", 3.0), s("g2", 0.5),
                s("g3", 0.0), s("g4", -1.0), s("g5", null), s(null, 5.0))));
    }

    @Test
    void peakDropPercentHandlesInsufficientHistoryZeroPeakAndNullCurrent() {
        assertNull(MetricWindowReducer.peakDropPercent(null));
        assertNull(MetricWindowReducer.peakDropPercent(List.of(s("cluster", 100.0))));

        assertEquals(0.0, MetricWindowReducer.peakDropPercent(List.of(
                s("cluster", null), s("cluster", 0.0))));
        assertEquals(75.0, MetricWindowReducer.peakDropPercent(List.of(
                s("cluster", 100.0), s("cluster", 25.0))));
        assertEquals(100.0, MetricWindowReducer.peakDropPercent(List.of(
                s("cluster", 100.0), s("cluster", null))));
        assertEquals(0.0, MetricWindowReducer.peakDropPercent(List.of(
                s("cluster", 10.0), s("cluster", 80.0))));
    }

    @Test
    void reduceProducesTypedWindow() {
        InspectionMetricWindow w = MetricWindowReducer.reduce(
                List.of(s("t1", 0.0), s("t2", 4.0), s("t2", 1.0)),
                List.of(s("g1", 2.0), s("g1", 3.0), s("g2", 0.0)),
                List.of(s("cluster", 100.0), s("cluster", 40.0)),
                List.of(s("cluster", 1.0)));
        assertEquals(Map.of("t1", 0.0, "t2", 4.0), w.topicPeakRates());
        assertEquals(1, w.distinctActiveRebalanceKeys());
        assertEquals(60.0, w.produceRateDrop());
        assertNull(w.consumeRateDrop());
        assertEquals(5, InspectionMetricWindow.TRAFFIC_WINDOW_MINUTES);
        assertEquals(2, InspectionMetricWindow.RATE_WINDOW_HOURS);
        assertEquals(6, InspectionMetricWindow.REBALANCE_WINDOW_HOURS);
    }
}
