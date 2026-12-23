package cn.com.cintel.kafkamonitor.service.consumption;

import cn.com.cintel.kafkamonitor.entity.ConsumerHourlyStat;
import cn.com.cintel.kafkamonitor.entity.ConsumerOffsetBaseline;
import cn.com.cintel.kafkamonitor.entity.ProduceHourlyStat;
import cn.com.cintel.kafkamonitor.entity.TopicOffsetBaseline;
import cn.com.cintel.kafkamonitor.service.consumption.StatDeltaLedger.Baseline;
import cn.com.cintel.kafkamonitor.service.consumption.StatDeltaLedger.BaselineDecision;
import cn.com.cintel.kafkamonitor.service.consumption.StatDeltaLedger.BaselineKey;
import cn.com.cintel.kafkamonitor.service.consumption.StatDeltaLedger.RoundDecision;
import cn.com.cintel.kafkamonitor.service.consumption.StatDeltaLedger.Sample;
import cn.com.cintel.kafkamonitor.service.consumption.StatDeltaLedger.Side;
import cn.com.cintel.kafkamonitor.service.consumption.StatDeltaLedger.Stat;
import cn.com.cintel.kafkamonitor.service.consumption.StatDeltaLedger.StatDecision;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * 采集轮次的 side 适配 seam（ADR 0049）：纯 hydration / decision→entity 更新函数与共用
 * load→apply→save 管线，复用 ADR-0033 的 {@link StatDeltaLedger} 状态机。
 *
 * <p>纯 Java，无 Spring / DB / Kafka 调用；唯一类型依赖为内存中的实体 POJO，不触发 JPA 持久化。
 * 消费/生产两侧的差异由 {@link ConsumeSideAdapter} 与 {@link ProduceSideAdapter} 承载，
 * 首次建基线 / 重置归零 / 活跃生产者 -1 等语义全部保留在 ledger 与适配器内。
 */
public interface StatRoundMapping<B, S> {

    static StatRoundMapping<ConsumerOffsetBaseline, ConsumerHourlyStat> consumeSide(
            String cluster, LocalDateTime statHour) {
        return new ConsumeSideAdapter(cluster, statHour);
    }

    static StatRoundMapping<TopicOffsetBaseline, ProduceHourlyStat> produceSide(
            String cluster, LocalDateTime statHour) {
        return new ProduceSideAdapter(cluster, statHour);
    }

    /** 基线实体 → 账本基线键。 */
    BaselineKey baselineKey(B entity);

    /** 基线实体 hydration；null 位点按 0 处理。 */
    Baseline hydrateBaseline(B entity);

    /** 统计实体 → 统计累计键。 */
    String statKey(S entity);

    /** 统计实体 hydration；null 消息数按 0 处理。 */
    Stat hydrateStat(S entity);

    /** 首次基线决策 → 新建基线实体。 */
    B createBaseline(BaselineKey key);

    /** 首次统计决策 → 新建统计实体。 */
    S createStat(StatDecision decision);

    /** 基线决策 → 更新实体（含 updatedAt）。 */
    void applyBaseline(B entity, BaselineDecision decision, LocalDateTime now);

    /** 统计决策 → 更新实体（含 updatedAt；activeProducers 为 null 时不覆盖）。 */
    void applyStat(S entity, StatDecision decision, LocalDateTime now);

    /**
     * 单一 load→apply→save 管线：先 hydrate 两侧索引，再交给账本计算决策，
     * 最后按「基线全量刷新、统计仅脏键」落库；空保存列表不触发 save。
     */
    default RoundDecision persist(Side side, List<B> loadedBaselines, List<S> loadedStats,
                                  List<Sample> samples, LocalDateTime now,
                                  Consumer<List<B>> saveBaselines, Consumer<List<S>> saveStats) {
        Map<BaselineKey, B> baselineEntities = new HashMap<>();
        Map<BaselineKey, Baseline> baselines = new HashMap<>();
        for (B entity : loadedBaselines) {
            BaselineKey key = baselineKey(entity);
            baselineEntities.put(key, entity);
            baselines.put(key, hydrateBaseline(entity));
        }
        Map<String, S> statEntities = new HashMap<>();
        Map<String, Stat> stats = new HashMap<>();
        for (S entity : loadedStats) {
            String key = statKey(entity);
            statEntities.put(key, entity);
            stats.put(key, hydrateStat(entity));
        }

        StatDeltaLedger ledger = new StatDeltaLedger(baselines, stats);
        for (Sample sample : samples) {
            ledger.apply(side, sample);
        }
        RoundDecision decision = ledger.decision();

        List<B> baselineSaves = new ArrayList<>();
        for (BaselineDecision d : decision.baselineSaves()) {
            B entity = baselineEntities.get(d.key());
            if (entity == null) {
                entity = createBaseline(d.key());
                baselineEntities.put(d.key(), entity);
            }
            applyBaseline(entity, d, now);
            baselineSaves.add(entity);
        }
        if (!baselineSaves.isEmpty()) {
            saveBaselines.accept(baselineSaves);
        }

        List<S> statSaves = new ArrayList<>();
        for (StatDecision d : decision.statSaves()) {
            S entity = statEntities.get(d.statKey());
            if (entity == null) {
                entity = createStat(d);
                statEntities.put(d.statKey(), entity);
            }
            applyStat(entity, d, now);
            statSaves.add(entity);
        }
        if (!statSaves.isEmpty()) {
            saveStats.accept(statSaves);
        }
        return decision;
    }

    /** 消费侧适配器：基线按 topic+group+partition，统计按 topic+group。 */
    final class ConsumeSideAdapter implements StatRoundMapping<ConsumerOffsetBaseline, ConsumerHourlyStat> {
        private final String cluster;
        private final LocalDateTime statHour;

        ConsumeSideAdapter(String cluster, LocalDateTime statHour) {
            this.cluster = cluster;
            this.statHour = statHour;
        }

        @Override
        public BaselineKey baselineKey(ConsumerOffsetBaseline entity) {
            return BaselineKey.consume(entity.getTopicName(), entity.getGroupId(), entity.getPartition());
        }

        @Override
        public Baseline hydrateBaseline(ConsumerOffsetBaseline entity) {
            return new Baseline(entity.getLastOffset() == null ? 0L : entity.getLastOffset());
        }

        @Override
        public String statKey(ConsumerHourlyStat entity) {
            return StatDeltaLedger.consumerStatKey(entity.getTopicName(), entity.getGroupId());
        }

        @Override
        public Stat hydrateStat(ConsumerHourlyStat entity) {
            return new Stat(entity.getMsgCount() == null ? 0L : entity.getMsgCount(), null);
        }

        @Override
        public ConsumerOffsetBaseline createBaseline(BaselineKey key) {
            return ConsumerOffsetBaseline.builder()
                    .clusterName(cluster)
                    .topicName(key.topic())
                    .groupId(key.groupId())
                    .partition(key.partition())
                    .build();
        }

        @Override
        public ConsumerHourlyStat createStat(StatDecision decision) {
            return ConsumerHourlyStat.builder()
                    .statHour(statHour)
                    .clusterName(cluster)
                    .topicName(decision.topic())
                    .groupId(decision.groupId())
                    .msgCount(0L)
                    .build();
        }

        @Override
        public void applyBaseline(ConsumerOffsetBaseline entity, BaselineDecision decision, LocalDateTime now) {
            entity.setLastOffset(decision.lastOffset());
            entity.setUpdatedAt(now);
        }

        @Override
        public void applyStat(ConsumerHourlyStat entity, StatDecision decision, LocalDateTime now) {
            entity.setMsgCount(decision.msgCount());
            entity.setUpdatedAt(now);
        }
    }

    /** 生产侧适配器：基线/统计均按 topic，统计另带活跃生产者计数（-1 表示未知，不覆盖）。 */
    final class ProduceSideAdapter implements StatRoundMapping<TopicOffsetBaseline, ProduceHourlyStat> {
        private final String cluster;
        private final LocalDateTime statHour;

        ProduceSideAdapter(String cluster, LocalDateTime statHour) {
            this.cluster = cluster;
            this.statHour = statHour;
        }

        @Override
        public BaselineKey baselineKey(TopicOffsetBaseline entity) {
            return BaselineKey.produce(entity.getTopicName());
        }

        @Override
        public Baseline hydrateBaseline(TopicOffsetBaseline entity) {
            return new Baseline(entity.getLastOffset() == null ? 0L : entity.getLastOffset());
        }

        @Override
        public String statKey(ProduceHourlyStat entity) {
            return entity.getTopicName();
        }

        @Override
        public Stat hydrateStat(ProduceHourlyStat entity) {
            return new Stat(entity.getMsgCount() == null ? 0L : entity.getMsgCount(),
                    entity.getActiveProducers());
        }

        @Override
        public TopicOffsetBaseline createBaseline(BaselineKey key) {
            return TopicOffsetBaseline.builder()
                    .clusterName(cluster)
                    .topicName(key.topic())
                    .build();
        }

        @Override
        public ProduceHourlyStat createStat(StatDecision decision) {
            return ProduceHourlyStat.builder()
                    .statHour(statHour)
                    .clusterName(cluster)
                    .topicName(decision.topic())
                    .msgCount(0L)
                    .activeProducers(0)
                    .build();
        }

        @Override
        public void applyBaseline(TopicOffsetBaseline entity, BaselineDecision decision, LocalDateTime now) {
            entity.setLastOffset(decision.lastOffset());
            entity.setUpdatedAt(now);
        }

        @Override
        public void applyStat(ProduceHourlyStat entity, StatDecision decision, LocalDateTime now) {
            entity.setMsgCount(decision.msgCount());
            if (decision.activeProducers() != null) {
                entity.setActiveProducers(decision.activeProducers());
            }
            entity.setUpdatedAt(now);
        }
    }
}
