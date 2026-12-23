package cn.com.cintel.kafkamonitor.service.consumption;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 采集基线账本（纯状态机）：基线索引 → delta → 脏键 → 持久化决策。
 *
 * <p>仅依赖 {@code java.util} 与同包纯规划器，无 Spring / DB / Kafka 依赖。
 * 消费侧与生产侧共用同一套「首次建基线 / 负增量归零 / 刷新基线 / 仅脏键落库」状态机，
 * 差异通过 {@link Side} 与采样中的 activeProducers 表达（-1 表示未知，不覆盖生产者计数）。
 */
public final class StatDeltaLedger {

    private static final char SEP = '\u0001';

    public enum Side { CONSUME, PRODUCE }

    /** 基线键：消费侧为 topic+group+partition，生产侧为 topic；statKey 为统计累计键。 */
    public record BaselineKey(String topic, String groupId, Integer partition, String statKey) {
        public static BaselineKey consume(String topic, String groupId, Integer partition) {
            return new BaselineKey(topic, groupId, partition, consumerStatKey(topic, groupId));
        }

        public static BaselineKey produce(String topic) {
            return new BaselineKey(topic, null, null, topic);
        }
    }

    /** 基线状态：上次位点。 */
    public record Baseline(long lastOffset) {
    }

    /** 统计状态：当前小时累计消息数与活跃生产者（-1 或 null 表示未知）。 */
    public record Stat(long msgCount, Integer activeProducers) {
    }

    /** 单条采样输入；activeProducers 仅生产侧有值。 */
    public record Sample(BaselineKey key, long currentOffset, Integer activeProducers) {
    }

    /** 基线持久化决策：created 表示首次建基线（本轮不累加统计）。 */
    public record BaselineDecision(BaselineKey key, long lastOffset, boolean created) {
    }

    /** 统计持久化决策：msgCount 为累计后消息数；activeProducers 非 null 时才覆盖统计值。 */
    public record StatDecision(String statKey, String topic, String groupId,
                               long msgCount, Integer activeProducers) {
    }

    /** 整轮持久化决策：基线全量刷新，统计仅脏键落库。 */
    public record RoundDecision(List<BaselineDecision> baselineSaves,
                                List<StatDecision> statSaves,
                                Set<String> dirtyStatKeys) {
    }

    private final Map<BaselineKey, Baseline> baselineIndex;
    private final Map<String, Stat> statIndex;
    private final List<BaselineDecision> baselineSaves = new ArrayList<>();
    private final Map<String, BaselineKey> statKeys = new HashMap<>();
    private final Set<String> dirtyStatKeys = new LinkedHashSet<>();
    private final Map<String, Integer> dirtyProducers = new HashMap<>();

    public StatDeltaLedger(Map<BaselineKey, Baseline> baselineIndex, Map<String, Stat> statIndex) {
        this.baselineIndex = new HashMap<>(baselineIndex);
        this.statIndex = new HashMap<>(statIndex);
    }

    /** 消费侧统计累计键：topic + SEP + groupId。 */
    public static String consumerStatKey(String topic, String groupId) {
        return topic + SEP + groupId;
    }

    /** 处理一条采样：首次建基线不累加；delta <= 0 按 0 处理但刷新基线。 */
    public void apply(Side side, Sample sample) {
        BaselineKey key = sample.key();
        Baseline base = baselineIndex.get(key);
        if (base == null) {
            baselineIndex.put(key, new Baseline(sample.currentOffset()));
            baselineSaves.add(new BaselineDecision(key, sample.currentOffset(), true));
            return;
        }
        long delta = ConsumptionStatPlanner.delta(sample.currentOffset(), base.lastOffset());
        boolean touchStat = side == Side.PRODUCE
                ? (delta > 0 || sample.activeProducers() != null)
                : delta > 0;
        if (touchStat) {
            String statKey = key.statKey();
            statKeys.putIfAbsent(statKey, key);
            dirtyStatKeys.add(statKey);
            Integer producers = side == Side.PRODUCE ? sample.activeProducers() : null;
            if (producers != null && producers >= 0) {
                dirtyProducers.put(statKey, producers);
            }
            Stat current = statIndex.get(statKey);
            long msgCount = (current == null ? 0L : current.msgCount()) + delta;
            Integer activeProducers = dirtyProducers.containsKey(statKey)
                    ? dirtyProducers.get(statKey)
                    : (current == null ? null : current.activeProducers());
            statIndex.put(statKey, new Stat(msgCount, activeProducers));
        }
        baselineIndex.put(key, new Baseline(sample.currentOffset()));
        baselineSaves.add(new BaselineDecision(key, sample.currentOffset(), false));
    }

    /** 汇总本轮持久化决策。 */
    public RoundDecision decision() {
        List<StatDecision> statSaves = new ArrayList<>();
        for (String statKey : dirtyStatKeys) {
            BaselineKey key = statKeys.get(statKey);
            Stat stat = statIndex.get(statKey);
            statSaves.add(new StatDecision(statKey, key.topic(), key.groupId(),
                    stat == null ? 0L : stat.msgCount(), dirtyProducers.get(statKey)));
        }
        return new RoundDecision(List.copyOf(baselineSaves), statSaves, Set.copyOf(dirtyStatKeys));
    }
}
