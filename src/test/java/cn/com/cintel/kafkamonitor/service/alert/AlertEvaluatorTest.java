package cn.com.cintel.kafkamonitor.service.alert;

import cn.com.cintel.kafkamonitor.service.consumption.DeclineHit;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：固定 Clock + 构造 typed 前态，不连 DB / Kafka / 通知，不启动 Spring Context。 */
class AlertEvaluatorTest {

    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-12-22T10:00:00Z"), ZoneOffset.UTC);
    private static final LocalDateTime NOW = LocalDateTime.of(2026, 12, 22, 10, 0);

    private final AlertEvaluator evaluator = new AlertEvaluator();

    private static RuleSnapshot rule(double threshold, int forMinutes) {
        return new RuleSnapshot("r1", "GT", threshold, forMinutes, "CONSUMER_LAG_TOTAL");
    }

    private static DeclineHit drop(int coveredHours, String status) {
        return new DeclineHit("t1", "g1", 100L, 1000.0, 90.0, coveredHours, true, status);
    }

    @Test
    void evaluateConditionAllOperatorsAndBoundaries() {
        assertTrue(evaluator.evaluateCondition(10, 5, "GT"));
        assertFalse(evaluator.evaluateCondition(5, 5, "GT")); // 严格大于边界
        assertTrue(evaluator.evaluateCondition(6, 5, "GTE"));
        assertTrue(evaluator.evaluateCondition(5, 5, "GTE")); // 含等号
        assertTrue(evaluator.evaluateCondition(4, 5, "LT"));
        assertFalse(evaluator.evaluateCondition(5, 5, "LT"));
        assertTrue(evaluator.evaluateCondition(5, 5, "LTE"));
        assertFalse(evaluator.evaluateCondition(6, 5, "LTE"));
        assertTrue(evaluator.evaluateCondition(5, 5, "EQ"));
        assertTrue(evaluator.evaluateCondition(5.0000001, 5, "EQ")); // 1e-6 容差
        assertFalse(evaluator.evaluateCondition(5.01, 5, "EQ"));
        assertFalse(evaluator.evaluateCondition(4, 5, null)); // 默认 GT
    }

    @Test
    void conditionMetFiresOtherwiseResolves() {
        Decision unmet = evaluator.evaluateRule(rule(5, 1), 5.0,
                new AlertState(NOW.minusMinutes(5), null), CLOCK);
        assertTrue(unmet.needResolve());
        assertFalse(unmet.firing());
        assertEquals("condition_not_met", unmet.reason());

        Decision met = evaluator.evaluateRule(rule(5, 1), 6.0,
                new AlertState(NOW.minusMinutes(5), null), CLOCK);
        assertTrue(met.firing());
        assertTrue(met.shouldDispatch());
        assertFalse(met.needResolve());
        assertEquals("firing", met.reason());
    }

    @Test
    void forMinutesSustainStartAndReach() {
        RuleSnapshot r = rule(5, 3);

        Decision first = evaluator.evaluateRule(r, 6.0, new AlertState(null, null), CLOCK);
        assertTrue(first.breachStarted());
        assertFalse(first.firing());
        assertEquals("breach_started", first.reason());

        Decision notYet = evaluator.evaluateRule(r, 6.0,
                new AlertState(NOW.minusMinutes(2).minusSeconds(30), null), CLOCK);
        assertFalse(notYet.firing());
        assertFalse(notYet.needResolve());
        assertFalse(notYet.breachStarted());
        assertEquals("sustaining", notYet.reason());

        Decision reached = evaluator.evaluateRule(r, 6.0,
                new AlertState(NOW.minusMinutes(3), null), CLOCK);
        assertTrue(reached.firing());
        assertTrue(reached.shouldDispatch());
    }

    @Test
    void silencedStateDoesNothing() {
        Decision d = evaluator.evaluateRule(rule(5, 1), 6.0, AlertState.inSilence(), CLOCK);
        assertFalse(d.firing());
        assertFalse(d.needResolve());
        assertFalse(d.shouldDispatch());
        assertEquals("silenced", d.reason());
    }

    @Test
    void cooldownSuppressesDispatchUntilElapsed() {
        Decision cooling = evaluator.evaluateRule(rule(5, 1), 6.0,
                new AlertState(NOW.minusMinutes(5), NOW.minusMinutes(15)), CLOCK);
        assertTrue(cooling.firing());
        assertFalse(cooling.shouldDispatch());
        assertEquals("cooling_down", cooling.reason());

        Decision elapsed = evaluator.evaluateRule(rule(5, 1), 6.0,
                new AlertState(NOW.minusMinutes(5), NOW.minusMinutes(30)), CLOCK);
        assertTrue(elapsed.firing());
        assertTrue(elapsed.shouldDispatch());
    }

    @Test
    void suppressedClusterRecordsButDoesNotDispatch() {
        Decision d = evaluator.evaluateRule(rule(5, 1), 6.0,
                new AlertState(NOW.minusMinutes(5), null, true), CLOCK);
        assertTrue(d.firing());
        assertFalse(d.shouldDispatch());
        assertEquals("suppressed", d.reason());
    }

    @Test
    void dispatchDecisionIsReducedFromFire() {
        Decision d = evaluator.evaluateRule(rule(5, 1), 6.0,
                new AlertState(NOW.minusMinutes(5), null), CLOCK);
        assertTrue(d.firing());
        assertTrue(d.shouldDispatch());
        assertEquals("firing", d.reason());
    }

    @Test
    void dropOnlyHITParticipates() {
        assertFalse(evaluator.isHit(null));
        assertFalse(evaluator.isHit(drop(2, "NORMAL")));
        assertFalse(evaluator.isHit(drop(1, "INSUFFICIENT")));
        assertTrue(evaluator.isHit(drop(2, "HIT")));

        AlertState breached = new AlertState(NOW.minusMinutes(5), null);
        Decision normal = evaluator.evaluateRule(rule(50, 1), drop(2, "NORMAL"), breached, CLOCK);
        assertTrue(normal.needResolve());
        assertEquals("drop_not_hit", normal.reason());

        Decision insufficient = evaluator.evaluateRule(rule(50, 1), drop(1, "INSUFFICIENT"), breached, CLOCK);
        assertTrue(insufficient.needResolve());

        Decision hit = evaluator.evaluateRule(rule(50, 1), drop(2, "HIT"), breached, CLOCK);
        assertTrue(hit.firing());
        assertTrue(hit.shouldDispatch());
    }
}
