package cn.com.cintel.kafkamonitor.service.alert;

import cn.com.cintel.kafkamonitor.entity.AlertEvent;
import cn.com.cintel.kafkamonitor.entity.AlertNotificationConfig;
import cn.com.cintel.kafkamonitor.service.consumption.DeclineHit;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：抑制、冷却、恢复循环、渠道过滤、新建/更新事件变更，不连 DB / Kafka / 通知。 */
class AlertRoundCoordinatorTest {

    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-12-22T10:00:00Z"), ZoneOffset.UTC);
    private static final LocalDateTime NOW = LocalDateTime.of(2026, 12, 22, 10, 0);
    private static final long COOLDOWN = AlertState.DEFAULT_COOLDOWN_MINUTES;

    private final AlertRoundCoordinator coordinator = new AlertRoundCoordinator();

    private static AlertRoundCoordinator.ChannelPlan channelPlan(String channelIds) {
        return AlertRoundCoordinator.ChannelPlan.decode(channelIds);
    }

    private static AlertRoundCoordinator.RuleSpec spec(boolean suppressRelated, String channelIds) {
        return new AlertRoundCoordinator.RuleSpec(1L, "积压告警", "CONSUMER_LAG_TOTAL", "WARNING",
                "GT", 5.0, 1, suppressRelated, channelPlan(channelIds));
    }

    private static AlertNotificationConfig channel(long id, String name) {
        return AlertNotificationConfig.builder().id(id).name(name).build();
    }

    private static AlertRoundCoordinator.Target target(double value) {
        return new AlertRoundCoordinator.Target(null, null, value, null);
    }

    private AlertRoundCoordinator.RoundOutcome plan(AlertRoundCoordinator.RuleSpec rule,
                                                    List<AlertRoundCoordinator.Target> targets,
                                                    Map<String, AlertEvent> firingByAgg,
                                                    Map<String, LocalDateTime> breachStart,
                                                    boolean suppressNotify,
                                                    List<AlertNotificationConfig> enabled) {
        return coordinator.planRound(rule, "c1", NOW, CLOCK, targets, firingByAgg, breachStart,
                suppressNotify, COOLDOWN, enabled);
    }

    @Test
    void channelPlanDecodeAndSelectionPreserveFinalChannels() {
        List<AlertNotificationConfig> enabled = List.of(channel(1L, "inapp"), channel(2L, "webhook"), channel(3L, "mail"));
        assertTrue(channelPlan(null).all());
        assertTrue(channelPlan("  ").all());
        assertTrue(channelPlan("all").all());
        assertFalse(channelPlan("1,3").all());
        assertEquals(List.of("1", "3"), channelPlan("1,3").ids()); // 逗号串原样解码一次

        assertEquals(enabled, AlertRoundCoordinator.selectChannels(channelPlan(null), enabled));
        assertEquals(List.of("inapp", "mail"),
                AlertRoundCoordinator.selectChannels(channelPlan("1,3"), enabled).stream()
                        .map(AlertNotificationConfig::getName).toList());
        assertTrue(AlertRoundCoordinator.selectChannels(channelPlan("99"), enabled).isEmpty());
    }

    @Test
    void resolveSuppressedClustersUsesSuppressorRulesAndFiringEvents() {
        AlertRoundCoordinator.RuleSpec root = spec(true, null);
        AlertRoundCoordinator.RuleSpec derived = new AlertRoundCoordinator.RuleSpec(2L, "派生", "ONLINE_RATIO",
                "INFO", "LT", 90.0, 1, false, channelPlan(null));
        AlertEvent rootFiring = AlertEvent.builder().ruleId(1L).clusterName("c1").status("FIRING").build();
        AlertEvent nullFields = AlertEvent.builder().ruleId(null).clusterName("c2").status("FIRING").build();
        AlertEvent noCluster = AlertEvent.builder().ruleId(1L).clusterName(null).status("FIRING").build();

        assertEquals(Set.of("c1"), AlertRoundCoordinator.resolveSuppressedClusters(
                List.of(root, derived), List.of(rootFiring, nullFields, noCluster)));
        assertTrue(AlertRoundCoordinator.resolveSuppressedClusters(List.of(derived), List.of(rootFiring)).isEmpty());
    }

    @Test
    void newEventCarriesAllFieldsAndDispatchDecision() {
        AlertEvent firingEvent = AlertEvent.builder().ruleId(1L).clusterName("c1").status("FIRING").build();
        List<AlertNotificationConfig> enabled = List.of(channel(1L, "inapp"), channel(2L, "webhook"));
        Map<String, LocalDateTime> breachStart = Map.of("1:c1::", NOW.minusMinutes(5));

        AlertRoundCoordinator.RoundOutcome outcome = plan(spec(false, "2"), List.of(target(10.5)),
                Map.of(), new HashMap<>(breachStart), false, enabled);

        assertTrue(outcome.breachStartRemove().isEmpty());
        assertTrue(outcome.breachStartPut().isEmpty());
        assertEquals(1, outcome.changes().size());
        AlertRoundCoordinator.EventChange change = outcome.changes().get(0);
        assertTrue(change.dispatch());
        assertEquals(List.of("webhook"), change.channels().stream().map(AlertNotificationConfig::getName).toList());

        AlertEvent event = change.event();
        assertEquals(1L, event.getRuleId());
        assertEquals("积压告警", event.getRuleName());
        assertEquals("c1", event.getClusterName());
        assertEquals("CONSUMER_LAG_TOTAL", event.getMetricType());
        assertEquals("1|c1||", event.getAggKey());
        assertEquals("WARNING", event.getSeverity());
        assertEquals("GT", event.getConditionOp());
        assertEquals(10.5, event.getMetricValue());
        assertEquals(5.0, event.getThreshold());
        assertEquals("集群 [c1] 指标 [消费者组总积压] 当前值 10.50 > 阈值 5.00（规则：积压告警）", event.getMessage());
        assertEquals(AlertEventLifecycle.FIRING, event.getStatus());
        assertEquals(1, event.getOccurrenceCount());
        assertEquals(false, event.getSuppressed());
        assertEquals(0, event.getSuppressedCount());
        assertEquals(NOW, event.getFirstFiredAt());
        assertEquals(NOW, event.getLastFiredAt());
        assertEquals("", event.getNotifiedChannels());
    }

    @Test
    void suppressionRecordsEventWithoutDispatch() {
        List<AlertNotificationConfig> enabled = List.of(channel(1L, "inapp"));
        Map<String, LocalDateTime> breachStart = Map.of("1:c1::", NOW.minusMinutes(5));

        AlertRoundCoordinator.EventChange change = plan(spec(false, null), List.of(target(10.0)),
                Map.of(), breachStart, true, enabled).changes().get(0);

        assertFalse(change.dispatch());
        assertTrue(change.channels().isEmpty());
        assertEquals(true, change.event().getSuppressed());
        assertEquals(1, change.event().getSuppressedCount());
        assertEquals("", change.event().getNotifiedChannels());
    }

    @Test
    void cooldownSuppressesDispatchAndUpdatesExistingEvent() {
        AlertEvent existing = AlertEvent.builder()
                .ruleId(1L).aggKey("1|c1||").occurrenceCount(2).suppressed(false).suppressedCount(0)
                .lastFiredAt(NOW.minusMinutes(15)).notifiedChannels("inapp").build();
        Map<String, AlertEvent> firingByAgg = Map.of("1|c1||", existing);
        Map<String, LocalDateTime> breachStart = Map.of("1:c1::", NOW.minusMinutes(20));
        List<AlertNotificationConfig> enabled = List.of(channel(1L, "inapp"));

        AlertRoundCoordinator.EventChange cooling = plan(spec(false, null), List.of(target(9.0)),
                firingByAgg, breachStart, false, enabled).changes().get(0);
        assertFalse(cooling.dispatch());
        assertSame(existing, cooling.event());
        assertEquals(9.0, cooling.event().getMetricValue());
        assertEquals(3, cooling.event().getOccurrenceCount());
        assertEquals(NOW, cooling.event().getLastFiredAt());
        assertEquals(false, cooling.event().getSuppressed());
        assertEquals("inapp", cooling.event().getNotifiedChannels()); // 未派发时不改写

        // 冷却满 30 分钟：派发决策打开
        existing.setLastFiredAt(NOW.minusMinutes(30));
        AlertRoundCoordinator.EventChange elapsed = plan(spec(false, null), List.of(target(9.0)),
                firingByAgg, breachStart, false, enabled).changes().get(0);
        assertTrue(elapsed.dispatch());
        assertEquals(1, elapsed.channels().size());
        assertEquals(false, elapsed.event().getSuppressed());
    }

    @Test
    void suppressedExistingEventIncrementsSuppressedCount() {
        AlertEvent existing = AlertEvent.builder().ruleId(1L).aggKey("1|c1||")
                .occurrenceCount(1).suppressed(false).suppressedCount(0).build();
        Map<String, LocalDateTime> breachStart = Map.of("1:c1::", NOW.minusMinutes(5));

        AlertRoundCoordinator.EventChange change = plan(spec(false, null), List.of(target(8.0)),
                Map.of("1|c1||", existing), breachStart, true, List.of(channel(1L, "inapp"))).changes().get(0);

        assertFalse(change.dispatch());
        assertEquals(true, change.event().getSuppressed());
        assertEquals(1, change.event().getSuppressedCount());
        assertEquals(2, change.event().getOccurrenceCount());
    }

    @Test
    void recoveryLoopResolvesEventsNotHitInRound() {
        AlertEvent stale = AlertEvent.builder().ruleId(1L).aggKey("1|c1||").status("FIRING").build();
        Map<String, AlertEvent> firingByAgg = AlertRoundCoordinator.indexFiringByAgg(
                List.of(stale, AlertEvent.builder().status("FIRING").build()));
        assertEquals(1, firingByAgg.size());

        Map<String, LocalDateTime> breachStart = new HashMap<>(Map.of("1:c1::", NOW.minusMinutes(10)));
        AlertRoundCoordinator.RoundOutcome outcome = plan(spec(false, null), List.of(target(1.0)),
                firingByAgg, breachStart, false, List.of());

        assertTrue(outcome.breachStartRemove().contains("1:c1::"));
        assertTrue(outcome.breachStartPut().isEmpty());
        assertEquals(1, outcome.changes().size());
        assertFalse(outcome.changes().get(0).dispatch());
        assertSame(stale, outcome.changes().get(0).event());
        assertEquals(AlertEventLifecycle.RESOLVED, stale.getStatus());
        assertEquals(NOW, stale.getResolvedAt());
    }

    @Test
    void breachStartThenSustainingDoesNotResolveExistingEvent() {
        AlertRoundCoordinator.RuleSpec sustainedRule = new AlertRoundCoordinator.RuleSpec(1L, "积压告警",
                "CONSUMER_LAG_TOTAL", "WARNING", "GT", 5.0, 3, false, channelPlan(null));
        Map<String, LocalDateTime> breachStart = new HashMap<>();

        AlertRoundCoordinator.RoundOutcome first = plan(sustainedRule, List.of(target(10.0)),
                Map.of(), breachStart, false, List.of());
        assertTrue(first.breachStartPut().containsKey("1:c1::"));
        assertTrue(first.changes().isEmpty());

        breachStart.putAll(first.breachStartPut());
        AlertEvent firing = AlertEvent.builder().ruleId(1L).aggKey("1|c1||").status("FIRING").build();
        AlertRoundCoordinator.RoundOutcome second = plan(sustainedRule, List.of(target(10.0)),
                Map.of("1|c1||", firing), breachStart, false, List.of());
        assertTrue(second.changes().isEmpty()); // sustaining：既不开新事件，也不恢复
        assertEquals("FIRING", firing.getStatus());
    }

    @Test
    void dropHitsOnlyParticipateWhenHit() {
        AlertRoundCoordinator.RuleSpec dropRule = new AlertRoundCoordinator.RuleSpec(1L, "骤降",
                "CONSUMPTION_DROP", "WARNING", "GT", 50.0, 1, false, channelPlan(null));
        DeclineHit hit = new DeclineHit("t1", "g1", 100L, 1000.0, 90.0, 2, true, "HIT");
        DeclineHit normal = new DeclineHit("t2", "g2", 100L, 1000.0, 90.0, 2, true, "NORMAL");
        Map<String, LocalDateTime> breachStart = Map.of("1:c1:t1:g1", NOW.minusMinutes(5));

        AlertRoundCoordinator.RoundOutcome outcome = plan(dropRule,
                List.of(new AlertRoundCoordinator.Target("t1", "g1", 90.0, hit),
                        new AlertRoundCoordinator.Target("t2", "g2", 90.0, normal)),
                Map.of(), breachStart, false, List.of(channel(1L, "inapp")));

        assertEquals(1, outcome.changes().size());
        assertTrue(outcome.changes().get(0).dispatch());
        AlertEvent event = outcome.changes().get(0).event();
        assertEquals("t1", event.getTopicName());
        assertEquals("g1", event.getGroupId());
        assertEquals("集群 [c1] Topic [t1] 消费组 [g1] 消费量骤降 90.0% > 阈值 50.0%（规则：骤降）", event.getMessage());
        assertEquals(Set.of("1:c1:t2:g2"), outcome.breachStartRemove()); // 非 HIT 触发 needResolve 清理
    }
}
