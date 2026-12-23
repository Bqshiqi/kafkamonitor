package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.dto.ConsumptionStatConfigView;
import cn.com.cintel.kafkamonitor.entity.ConsumerHourlyStat;
import cn.com.cintel.kafkamonitor.entity.ConsumerOffsetBaseline;
import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import cn.com.cintel.kafkamonitor.entity.ProduceHourlyStat;
import cn.com.cintel.kafkamonitor.entity.TopicOffsetBaseline;
import cn.com.cintel.kafkamonitor.repository.ConsumerHourlyStatRepository;
import cn.com.cintel.kafkamonitor.repository.ConsumerOffsetBaselineRepository;
import cn.com.cintel.kafkamonitor.repository.KafkaClusterRepository;
import cn.com.cintel.kafkamonitor.repository.ProduceHourlyStatRepository;
import cn.com.cintel.kafkamonitor.repository.TopicOffsetBaselineRepository;
import cn.com.cintel.kafkamonitor.service.consumption.ConsumptionStatSource;
import cn.com.cintel.kafkamonitor.service.consumption.OffsetSample;
import cn.com.cintel.kafkamonitor.service.consumption.ProducerCount;
import cn.com.cintel.kafkamonitor.service.consumption.StatDeltaLedger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * 消费量 / 生产量统计采集任务。
 *
 * <p>每 5 分钟执行一次（与现有 30s/60s/5min 采集错峰）：
 * <ol>
 *   <li>读取统计范围（白名单 Topic）；为空则跳过；</li>
 *   <li>消费侧：拉取各消费者组提交位点，按分区求增量，累加到「当前小时」；</li>
 *   <li>生产侧：拉取白名单 Topic 的 log end offset 之和，求增量后累加到「当前小时」；</li>
 *   <li>位点重置 / 重建（增量为负）按 0 处理；首次出现只建基线不累加。</li>
 * </ol>
 * 增量按「本次采样时间所在的小时」归属，因此天粒度 = 当天小时之和。
 */
@Service
@EnableScheduling
public class ConsumptionStatCollectorService {

    private static final Logger log = LoggerFactory.getLogger(ConsumptionStatCollectorService.class);

    /** 采集周期：5 分钟 */
    private static final long COLLECT_DELAY_MS = 300_000L;
    /** 启动后延迟 2.5 分钟，与现有采集任务错峰 */
    private static final long COLLECT_INITIAL_DELAY_MS = 150_000L;
    /** 活跃生产者查询的 Topic 数上限（describeProducers 逐分区查询，控制开销） */
    private static final int MAX_PRODUCER_QUERY_TOPICS = 20;

    private final ConsumptionStatService statService;
    private final ConsumptionStatSource statSource;
    private final Clock clock;
    private final KafkaClusterRepository clusterRepository;
    private final ConsumerOffsetBaselineRepository consumerBaselineRepository;
    private final ConsumerHourlyStatRepository consumerStatRepository;
    private final TopicOffsetBaselineRepository topicBaselineRepository;
    private final ProduceHourlyStatRepository produceStatRepository;
    private final TransactionTemplate transactionTemplate;

    /** 统计数据保留天数（与查询侧保持一致，默认 7 天） */
    @Value("${consumption.retention-days:7}")
    private int retentionDays;

    @Autowired
    public ConsumptionStatCollectorService(ConsumptionStatService statService,
                                           ConsumptionStatSource statSource,
                                           KafkaClusterRepository clusterRepository,
                                           ConsumerOffsetBaselineRepository consumerBaselineRepository,
                                           ConsumerHourlyStatRepository consumerStatRepository,
                                           TopicOffsetBaselineRepository topicBaselineRepository,
                                           ProduceHourlyStatRepository produceStatRepository,
                                           PlatformTransactionManager transactionManager) {
        this(statService, statSource, clusterRepository, consumerBaselineRepository,
                consumerStatRepository, topicBaselineRepository, produceStatRepository,
                transactionManager, Clock.systemDefaultZone());
    }

    /** 测试入口：注入固定 Clock，使采样的归属小时可测。 */
    public ConsumptionStatCollectorService(ConsumptionStatService statService,
                                           ConsumptionStatSource statSource,
                                           KafkaClusterRepository clusterRepository,
                                           ConsumerOffsetBaselineRepository consumerBaselineRepository,
                                           ConsumerHourlyStatRepository consumerStatRepository,
                                           TopicOffsetBaselineRepository topicBaselineRepository,
                                           ProduceHourlyStatRepository produceStatRepository,
                                           PlatformTransactionManager transactionManager,
                                           Clock clock) {
        this.statService = statService;
        this.statSource = statSource;
        this.clock = clock;
        this.clusterRepository = clusterRepository;
        this.consumerBaselineRepository = consumerBaselineRepository;
        this.consumerStatRepository = consumerStatRepository;
        this.topicBaselineRepository = topicBaselineRepository;
        this.produceStatRepository = produceStatRepository;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
    }

    // ==================================================================
    // 采集主流程
    // ==================================================================

    @Scheduled(fixedDelay = COLLECT_DELAY_MS, initialDelay = COLLECT_INITIAL_DELAY_MS)
    public void collect() {
        List<KafkaCluster> clusters;
        try {
            clusters = clusterRepository.findByEnabledTrue();
        } catch (Exception e) {
            log.warn("消费量采集读取集群失败: {}", e.getMessage());
            return;
        }
        for (KafkaCluster cluster : clusters) {
            String name = cluster.getClusterName();
            try {
                collectCluster(name);
            } catch (Exception e) {
                log.warn("消费量采集失败 {}: {}", name, e.getMessage());
            }
        }
    }

    private void collectCluster(String cluster) {
        // 1. 统计范围
        Set<String> topics = effectiveTopics(cluster);
        if (topics.isEmpty()) {
            log.debug("集群 {} 未配置统计范围，跳过消费量采集", cluster);
            return;
        }

        LocalDateTime now = LocalDateTime.now(clock);
        LocalDateTime statHour = now.withMinute(0).withSecond(0).withNano(0);

        // 2. 拉取数据（Kafka 调用放在事务外）
        List<OffsetSample> samples;
        try {
            samples = statSource.listConsumerOffsetSamples(cluster);
        } catch (Exception e) {
            log.warn("拉取消费者组位点失败 {}: {}", cluster, e.getMessage());
            samples = List.of();
        }

        Map<String, Long> produceOffsets = statSource.getTopicEndOffsetsForTopics(cluster, topics);

        Map<String, Integer> producerCounts = collectActiveProducers(cluster, topics);

        // 3. 落库（短事务）
        final List<OffsetSample> sampleList = samples;
        transactionTemplate.executeWithoutResult(status ->
                persistRound(cluster, statHour, now, topics, sampleList, produceOffsets, producerCounts));
    }

    /** 统计范围：SPECIFIED 取配置列表；ALL 取集群全部非内部 Topic */
    private Set<String> effectiveTopics(String cluster) {
        ConsumptionStatConfigView cfg = statService.getConfig(cluster);
        if (ConsumptionStatConfigView.MODE_ALL.equals(cfg.getMode())) {
            return new TreeSet<>(statService.listCandidateTopics(cluster));
        }
        return new LinkedHashSet<>(cfg.getTopics() == null ? List.of() : cfg.getTopics());
    }

    /** 活跃生产者数量（辅助指标；查询失败或超出上限记 -1 表示未知） */
    private Map<String, Integer> collectActiveProducers(String cluster, Set<String> topics) {
        Map<String, Integer> counts = new HashMap<>();
        if (topics.isEmpty()) {
            return counts;
        }
        if (topics.size() > MAX_PRODUCER_QUERY_TOPICS) {
            log.debug("集群 {} 统计 Topic 数 {} 超过活跃生产者查询上限，跳过该辅助指标",
                    cluster, topics.size());
            return counts;
        }
        for (String topic : topics) {
            try {
                List<ProducerCount> producers = statSource.getTopicProducers(cluster, topic);
                if (producers == null) {
                    counts.put(topic, -1);
                    continue;
                }
                Set<Long> ids = new HashSet<>();
                for (ProducerCount p : producers) {
                    ids.add(p.producerId());
                }
                counts.put(topic, ids.size());
            } catch (Exception e) {
                counts.put(topic, -1);
            }
        }
        return counts;
    }

    // ==================================================================
    // 增量计算与落库
    // ==================================================================

    private void persistRound(String cluster, LocalDateTime statHour, LocalDateTime now,
                              Set<String> topics, List<OffsetSample> samples,
                              Map<String, Long> produceOffsets, Map<String, Integer> producerCounts) {

        // ---------- 消费侧 ----------
        Map<StatDeltaLedger.BaselineKey, ConsumerOffsetBaseline> consumerBaselineEntities = new HashMap<>();
        Map<StatDeltaLedger.BaselineKey, StatDeltaLedger.Baseline> consumerBaselines = new HashMap<>();
        for (ConsumerOffsetBaseline b : consumerBaselineRepository.findByClusterName(cluster)) {
            StatDeltaLedger.BaselineKey key = StatDeltaLedger.BaselineKey.consume(
                    b.getTopicName(), b.getGroupId(), b.getPartition());
            consumerBaselineEntities.put(key, b);
            consumerBaselines.put(key, new StatDeltaLedger.Baseline(
                    b.getLastOffset() == null ? 0L : b.getLastOffset()));
        }
        Map<String, ConsumerHourlyStat> consumerStatEntities = new HashMap<>();
        Map<String, StatDeltaLedger.Stat> consumerStats = new HashMap<>();
        for (ConsumerHourlyStat s : consumerStatRepository.findByClusterNameAndStatHour(cluster, statHour)) {
            String key = StatDeltaLedger.consumerStatKey(s.getTopicName(), s.getGroupId());
            consumerStatEntities.put(key, s);
            consumerStats.put(key, new StatDeltaLedger.Stat(
                    s.getMsgCount() == null ? 0L : s.getMsgCount(), null));
        }
        StatDeltaLedger consumerLedger = new StatDeltaLedger(consumerBaselines, consumerStats);
        for (OffsetSample o : samples) {
            if (o.topic() == null || !topics.contains(o.topic())) continue;
            consumerLedger.apply(StatDeltaLedger.Side.CONSUME, new StatDeltaLedger.Sample(
                    StatDeltaLedger.BaselineKey.consume(o.topic(), o.groupId(), o.partition()),
                    o.currentOffset(), null));
        }
        StatDeltaLedger.RoundDecision consumerDecision = consumerLedger.decision();
        List<ConsumerOffsetBaseline> baselineSaves = new ArrayList<>();
        for (StatDeltaLedger.BaselineDecision d : consumerDecision.baselineSaves()) {
            ConsumerOffsetBaseline base = consumerBaselineEntities.get(d.key());
            if (base == null) {
                base = ConsumerOffsetBaseline.builder()
                        .clusterName(cluster)
                        .topicName(d.key().topic())
                        .groupId(d.key().groupId())
                        .partition(d.key().partition())
                        .build();
                consumerBaselineEntities.put(d.key(), base);
            }
            base.setLastOffset(d.lastOffset());
            base.setUpdatedAt(now);
            baselineSaves.add(base);
        }
        if (!baselineSaves.isEmpty()) {
            consumerBaselineRepository.saveAll(baselineSaves);
        }
        List<ConsumerHourlyStat> consumerStatSaves = new ArrayList<>();
        for (StatDeltaLedger.StatDecision d : consumerDecision.statSaves()) {
            ConsumerHourlyStat stat = consumerStatEntities.get(d.statKey());
            if (stat == null) {
                stat = ConsumerHourlyStat.builder()
                        .statHour(statHour)
                        .clusterName(cluster)
                        .topicName(d.topic())
                        .groupId(d.groupId())
                        .msgCount(0L)
                        .updatedAt(now)
                        .build();
                consumerStatEntities.put(d.statKey(), stat);
            }
            stat.setMsgCount(d.msgCount());
            stat.setUpdatedAt(now);
            consumerStatSaves.add(stat);
        }
        if (!consumerStatSaves.isEmpty()) {
            consumerStatRepository.saveAll(consumerStatSaves);
        }

        // ---------- 生产侧 ----------
        Map<String, TopicOffsetBaseline> produceBaselineEntities = new HashMap<>();
        Map<StatDeltaLedger.BaselineKey, StatDeltaLedger.Baseline> produceBaselines = new HashMap<>();
        for (TopicOffsetBaseline b : topicBaselineRepository.findByClusterName(cluster)) {
            StatDeltaLedger.BaselineKey key = StatDeltaLedger.BaselineKey.produce(b.getTopicName());
            produceBaselineEntities.put(b.getTopicName(), b);
            produceBaselines.put(key, new StatDeltaLedger.Baseline(
                    b.getLastOffset() == null ? 0L : b.getLastOffset()));
        }
        Map<String, ProduceHourlyStat> produceStatEntities = new HashMap<>();
        Map<String, StatDeltaLedger.Stat> produceStats = new HashMap<>();
        for (ProduceHourlyStat s : produceStatRepository.findByClusterNameAndStatHour(cluster, statHour)) {
            produceStatEntities.put(s.getTopicName(), s);
            produceStats.put(s.getTopicName(), new StatDeltaLedger.Stat(
                    s.getMsgCount() == null ? 0L : s.getMsgCount(), s.getActiveProducers()));
        }
        StatDeltaLedger produceLedger = new StatDeltaLedger(produceBaselines, produceStats);
        for (Map.Entry<String, Long> e : produceOffsets.entrySet()) {
            String topic = e.getKey();
            if (!topics.contains(topic)) continue;
            long current = e.getValue() == null ? 0L : e.getValue();
            produceLedger.apply(StatDeltaLedger.Side.PRODUCE, new StatDeltaLedger.Sample(
                    StatDeltaLedger.BaselineKey.produce(topic), current, producerCounts.get(topic)));
        }
        StatDeltaLedger.RoundDecision produceDecision = produceLedger.decision();
        List<TopicOffsetBaseline> produceBaselineSaves = new ArrayList<>();
        for (StatDeltaLedger.BaselineDecision d : produceDecision.baselineSaves()) {
            TopicOffsetBaseline base = produceBaselineEntities.get(d.key().topic());
            if (base == null) {
                base = TopicOffsetBaseline.builder()
                        .clusterName(cluster)
                        .topicName(d.key().topic())
                        .build();
                produceBaselineEntities.put(d.key().topic(), base);
            }
            base.setLastOffset(d.lastOffset());
            base.setUpdatedAt(now);
            produceBaselineSaves.add(base);
        }
        if (!produceBaselineSaves.isEmpty()) {
            topicBaselineRepository.saveAll(produceBaselineSaves);
        }
        List<ProduceHourlyStat> produceStatSaves = new ArrayList<>();
        for (StatDeltaLedger.StatDecision d : produceDecision.statSaves()) {
            ProduceHourlyStat stat = produceStatEntities.get(d.statKey());
            if (stat == null) {
                stat = ProduceHourlyStat.builder()
                        .statHour(statHour)
                        .clusterName(cluster)
                        .topicName(d.topic())
                        .msgCount(0L)
                        .activeProducers(0)
                        .updatedAt(now)
                        .build();
                produceStatEntities.put(d.statKey(), stat);
            }
            stat.setMsgCount(d.msgCount());
            if (d.activeProducers() != null) {
                stat.setActiveProducers(d.activeProducers());
            }
            stat.setUpdatedAt(now);
            produceStatSaves.add(stat);
        }
        if (!produceStatSaves.isEmpty()) {
            produceStatRepository.saveAll(produceStatSaves);
        }

        log.debug("消费量采集完成 cluster={} topics={} groups={} 消费累计键={} 生产累计键={}",
                cluster, topics.size(), samples.size(),
                consumerDecision.dirtyStatKeys().size(), produceDecision.dirtyStatKeys().size());
    }

    // ==================================================================
    // 保留期清理
    // ==================================================================

    /** 每日清理：统计数据保留 7 天；基线移除已不在统计范围内的 Topic */
    @Scheduled(cron = "0 45 3 * * ?")
    public void cleanupExpired() {
        int days = Math.max(retentionDays, 1);
        LocalDateTime before = LocalDate.now(clock).minusDays(days).atStartOfDay();
        try {
            transactionTemplate.executeWithoutResult(status -> {
                consumerStatRepository.deleteByStatHourBefore(before);
                produceStatRepository.deleteByStatHourBefore(before);
            });
            log.info("消费量统计清理完成（保留 {} 天，清理 {} 之前的数据）", days, before);
        } catch (Exception e) {
            log.warn("消费量统计清理失败: {}", e.getMessage());
        }

        // 基线清理独立执行，避免与统计清理互为影响
        List<KafkaCluster> clusters;
        try {
            clusters = clusterRepository.findByEnabledTrue();
        } catch (Exception e) {
            log.warn("基线清理读取集群失败: {}", e.getMessage());
            return;
        }
        for (KafkaCluster cluster : clusters) {
            try {
                cleanupStaleBaselines(cluster.getClusterName());
            } catch (Exception e) {
                log.warn("基线清理失败 {}: {}", cluster.getClusterName(), e.getMessage());
            }
        }
    }

    private void cleanupStaleBaselines(String cluster) {
        Set<String> topics = effectiveTopics(cluster);

        Set<String> staleConsumerTopics = new TreeSet<>();
        for (ConsumerOffsetBaseline b : consumerBaselineRepository.findByClusterName(cluster)) {
            if (b.getTopicName() != null && !topics.contains(b.getTopicName())) {
                staleConsumerTopics.add(b.getTopicName());
            }
        }
        Set<String> staleProduceTopics = new TreeSet<>();
        for (TopicOffsetBaseline b : topicBaselineRepository.findByClusterName(cluster)) {
            if (b.getTopicName() != null && !topics.contains(b.getTopicName())) {
                staleProduceTopics.add(b.getTopicName());
            }
        }
        if (staleConsumerTopics.isEmpty() && staleProduceTopics.isEmpty()) {
            return;
        }
        transactionTemplate.executeWithoutResult(status -> {
            staleConsumerTopics.forEach(t -> consumerBaselineRepository.deleteByClusterNameAndTopicName(cluster, t));
            staleProduceTopics.forEach(t -> topicBaselineRepository.deleteByClusterNameAndTopicName(cluster, t));
        });
        log.info("基线清理完成 cluster={} 移除消费 Topic {} 个、生产 Topic {} 个",
                cluster, staleConsumerTopics.size(), staleProduceTopics.size());
    }

}
