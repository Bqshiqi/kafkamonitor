package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.dto.ConsumptionStatConfigView;
import cn.com.cintel.kafkamonitor.dto.ConsumptionStatResult;
import cn.com.cintel.kafkamonitor.dto.ConsumptionStatSeries;
import cn.com.cintel.kafkamonitor.dto.TopicInfo;
import cn.com.cintel.kafkamonitor.entity.ConsumerHourlyStat;
import cn.com.cintel.kafkamonitor.entity.ConsumerStatTopic;
import cn.com.cintel.kafkamonitor.entity.ProduceHourlyStat;
import cn.com.cintel.kafkamonitor.entity.TopicRecord;
import cn.com.cintel.kafkamonitor.repository.ConsumerHourlyStatRepository;
import cn.com.cintel.kafkamonitor.repository.ConsumerStatTopicRepository;
import cn.com.cintel.kafkamonitor.repository.ProduceHourlyStatRepository;
import cn.com.cintel.kafkamonitor.repository.TopicRecordRepository;
import cn.com.cintel.kafkamonitor.service.consumption.CompareResult;
import cn.com.cintel.kafkamonitor.service.consumption.ConsumptionStatPlanner;
import cn.com.cintel.kafkamonitor.service.consumption.ConsumptionStatPlanner.BucketPlan;
import cn.com.cintel.kafkamonitor.service.consumption.ConsumptionStatPlanner.ConsumeAggregate;
import cn.com.cintel.kafkamonitor.service.consumption.ConsumptionStatPlanner.HourlyRow;
import cn.com.cintel.kafkamonitor.service.consumption.ConsumptionStatPlanner.ProduceAggregate;
import cn.com.cintel.kafkamonitor.service.consumption.ConsumptionStatSource;
import cn.com.cintel.kafkamonitor.service.consumption.DeclineReport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * 消费量 / 生产量统计服务（配置 + 查询）。
 *
 * <p>数据来源：{@code consumer_hourly_stat}（按「集群 × Topic × 消费者组 × 小时」）
 * 与 {@code produce_hourly_stat}（按「集群 × Topic × 小时」）。
 * 天粒度由小时数据实时汇总，不单独存储。
 */
@Service
public class ConsumptionStatService {

    private static final Logger log = LoggerFactory.getLogger(ConsumptionStatService.class);

    public static final String TYPE_CONSUME = "CONSUME";
    public static final String TYPE_PRODUCE = "PRODUCE";

    public static final String GRAN_HOUR = "HOUR";
    public static final String GRAN_DAY = "DAY";

    private static final String PRODUCE_SERIES_NAME = "生产量";

    private final ConsumerStatTopicRepository statTopicRepository;
    private final ConsumerHourlyStatRepository consumerStatRepository;
    private final ProduceHourlyStatRepository produceStatRepository;
    private final TopicRecordRepository topicRecordRepository;
    private final ConsumptionStatSource statSource;
    private final Clock clock;

    @Autowired
    public ConsumptionStatService(ConsumerStatTopicRepository statTopicRepository,
                                  ConsumerHourlyStatRepository consumerStatRepository,
                                  ProduceHourlyStatRepository produceStatRepository,
                                  TopicRecordRepository topicRecordRepository,
                                  ConsumptionStatSource statSource) {
        this(statTopicRepository, consumerStatRepository, produceStatRepository,
                topicRecordRepository, statSource, Clock.systemDefaultZone());
    }

    /** 测试入口：注入固定 Clock，使时间桶与检测点可测（不连 DB/Kafka）。 */
    public ConsumptionStatService(ConsumerStatTopicRepository statTopicRepository,
                                  ConsumerHourlyStatRepository consumerStatRepository,
                                  ProduceHourlyStatRepository produceStatRepository,
                                  TopicRecordRepository topicRecordRepository,
                                  ConsumptionStatSource statSource,
                                  Clock clock) {
        this.statTopicRepository = statTopicRepository;
        this.consumerStatRepository = consumerStatRepository;
        this.produceStatRepository = produceStatRepository;
        this.topicRecordRepository = topicRecordRepository;
        this.statSource = statSource;
        this.clock = clock;
    }

    // ==================================================================
    // 统计范围配置
    // ==================================================================

    /** 查询某集群的统计范围配置 */
    public ConsumptionStatConfigView getConfig(String cluster) {
        List<ConsumerStatTopic> rows = statTopicRepository.findByClusterName(cluster);
        boolean all = rows.stream()
                .anyMatch(r -> ConsumerStatTopic.WILDCARD.equals(r.getTopicName())
                        && !Boolean.FALSE.equals(r.getEnabled()));
        List<String> topics = rows.stream()
                .filter(r -> !ConsumerStatTopic.WILDCARD.equals(r.getTopicName()))
                .filter(r -> !Boolean.FALSE.equals(r.getEnabled()))
                .map(ConsumerStatTopic::getTopicName)
                .sorted()
                .collect(Collectors.toList());
        ConsumerStatTopic latest = rows.stream()
                .max(Comparator.comparing(r -> r.getUpdatedAt() == null ? LocalDateTime.MIN : r.getUpdatedAt()))
                .orElse(null);
        return ConsumptionStatConfigView.builder()
                .clusterName(cluster)
                .mode(all ? ConsumptionStatConfigView.MODE_ALL : ConsumptionStatConfigView.MODE_SPECIFIED)
                .topics(topics)
                .topicCount(all ? -1 : topics.size())
                .updatedBy(latest == null ? null : latest.getUpdatedBy())
                .updatedAt(latest == null ? null : latest.getUpdatedAt())
                .build();
    }

    /** 覆盖式更新统计范围配置：以 upsert 方式使该集群配置最终等于目标集合 */
    @Transactional
    public ConsumptionStatConfigView updateConfig(String cluster, ConsumptionStatConfigView body, String updatedBy) {
        LocalDateTime now = LocalDateTime.now();
        boolean all = body != null && ConsumptionStatConfigView.MODE_ALL.equalsIgnoreCase(body.getMode());

        // 目标 topic：ALL 模式只有通配行；否则沿用原有过滤、去重保序逻辑
        Set<String> target = new LinkedHashSet<>();
        if (all) {
            target.add(ConsumerStatTopic.WILDCARD);
        } else if (body != null && body.getTopics() != null) {
            body.getTopics().stream()
                    .filter(t -> t != null && !t.isBlank())
                    .map(String::trim)
                    .filter(t -> !ConsumerStatTopic.WILDCARD.equals(t))
                    .forEach(target::add);
        }

        // 现有配置行按 topicName 建索引；同键走更新而非新建，避免唯一键冲突
        Map<String, ConsumerStatTopic> existing = statTopicRepository.findByClusterName(cluster).stream()
                .collect(Collectors.toMap(ConsumerStatTopic::getTopicName, Function.identity(), (a, b) -> a));

        for (String topicName : target) {
            ConsumerStatTopic entity = existing.remove(topicName);
            if (entity == null) {
                entity = ConsumerStatTopic.builder()
                        .clusterName(cluster)
                        .topicName(topicName)
                        .build();
            }
            entity.setEnabled(true);
            entity.setUpdatedBy(updatedBy);
            entity.setUpdatedAt(now);
            statTopicRepository.save(entity);
        }

        // 剩余即为「现有但不在目标集合」的旧行，删除以保持全量覆盖语义
        for (ConsumerStatTopic stale : existing.values()) {
            statTopicRepository.delete(stale);
        }
        return getConfig(cluster);
    }

    /**
     * 候选 Topic 列表（配置弹窗勾选用）。
     * 优先从集群实时拉取（同时刷新 topic_record），失败时回退到数据库记录。
     */
    public List<String> listCandidateTopics(String cluster) {
        try {
            List<TopicInfo> live = statSource.listTopics(cluster);
            if (live != null && !live.isEmpty()) {
                return live.stream()
                        .map(TopicInfo::getName)
                        .filter(t -> t != null && !t.startsWith("__"))
                        .distinct()
                        .sorted()
                        .collect(Collectors.toList());
            }
        } catch (Exception e) {
            log.warn("实时获取候选 Topic 失败，回退数据库记录: {}", e.getMessage());
        }
        try {
            return topicRecordRepository.findByClusterName(cluster).stream()
                    .map(TopicRecord::getTopicName)
                    .filter(t -> t != null && !t.startsWith("__"))
                    .distinct()
                    .sorted()
                    .collect(Collectors.toList());
        } catch (Exception e) {
            log.warn("读取候选 Topic 失败: {}", e.getMessage());
            return List.of();
        }
    }

    /** 已纳入统计的 Topic 列表（查询下拉用；ALL 模式返回候选 Topic） */
    public List<String> listStatTopics(String cluster) {
        ConsumptionStatConfigView cfg = getConfig(cluster);
        if (ConsumptionStatConfigView.MODE_ALL.equals(cfg.getMode())) {
            return listCandidateTopics(cluster);
        }
        return cfg.getTopics();
    }

    // ==================================================================
    // 统计查询
    // ==================================================================

    /**
     * 查询消费量 / 生产量统计。
     *
     * @param type        CONSUME / PRODUCE
     * @param granularity HOUR / DAY
     * @param range       时间桶数量（按粒度解释：小时数 / 天数）
     * @param groups      仅消费量：需要展示的消费者组（为空表示全部）
     */
    public ConsumptionStatResult query(String cluster, String topic, String type, String granularity,
                                       Integer range, List<String> groups) {
        boolean isProduce = TYPE_PRODUCE.equalsIgnoreCase(type);
        BucketPlan plan = ConsumptionStatPlanner.generateBuckets(LocalDateTime.now(clock), granularity, range);

        long[] totals;
        List<ConsumptionStatSeries> series;
        List<String> groupNames;
        Double avgActiveProducers = null;

        if (isProduce) {
            List<HourlyRow> rows = produceStatRepository
                    .findByClusterNameAndTopicNameAndStatHourGreaterThanEqualAndStatHourLessThanOrderByStatHourAsc(
                            cluster, topic, plan.from(), plan.to()).stream()
                    .map(r -> new HourlyRow(r.getStatHour(), r.getTopicName(), null,
                            r.getMsgCount(), r.getActiveProducers()))
                    .collect(Collectors.toList());
            ProduceAggregate agg = ConsumptionStatPlanner.aggregateProduce(rows, plan, PRODUCE_SERIES_NAME);
            totals = agg.totals();
            series = agg.series().stream()
                    .map(s -> ConsumptionStatSeries.builder()
                            .name(s.name()).values(s.values()).total(s.total()).build())
                    .collect(Collectors.toList());
            avgActiveProducers = agg.avgActiveProducers();
            groupNames = new ArrayList<>();
        } else {
            List<HourlyRow> rows = consumerStatRepository
                    .findByClusterNameAndTopicNameAndStatHourGreaterThanEqualAndStatHourLessThanOrderByStatHourAsc(
                            cluster, topic, plan.from(), plan.to()).stream()
                    .map(r -> new HourlyRow(r.getStatHour(), r.getTopicName(), r.getGroupId(),
                            r.getMsgCount(), null))
                    .collect(Collectors.toList());
            Set<String> filter = (groups == null || groups.isEmpty())
                    ? null
                    : groups.stream().filter(s -> s != null && !s.isBlank()).collect(Collectors.toSet());
            ConsumeAggregate agg = ConsumptionStatPlanner.aggregateConsume(rows, plan, filter);
            totals = agg.totals();
            series = agg.series().stream()
                    .map(s -> ConsumptionStatSeries.builder()
                            .name(s.name()).values(s.values()).total(s.total()).build())
                    .collect(Collectors.toList());
            groupNames = agg.groupNames();
        }

        long grandTotal = 0;
        for (long v : totals) {
            grandTotal += v;
        }

        return ConsumptionStatResult.builder()
                .clusterName(cluster)
                .topicName(topic)
                .type(isProduce ? TYPE_PRODUCE : TYPE_CONSUME)
                .granularity(plan.byDay() ? GRAN_DAY : GRAN_HOUR)
                .from(plan.from())
                .to(plan.to())
                .buckets(plan.labels())
                .totals(Arrays.stream(totals).boxed().collect(Collectors.toList()))
                .grandTotal(grandTotal)
                .series(series)
                .groups(groupNames)
                .avgActiveProducers(avgActiveProducers)
                .build();
    }

    // ==================================================================
    // 生产 vs 消费对比 / 按分区拆解
    // ==================================================================

    /**
     * 生产量 vs 消费量对比：两次查询复用同一批时间桶，返回可直接双线绘制的两条合计序列。
     */
    public Map<String, Object> compare(String cluster, String topic, String granularity,
                                       Integer range, List<String> groups) {
        ConsumptionStatResult consume = query(cluster, topic, TYPE_CONSUME, granularity, range, groups);
        ConsumptionStatResult produce = query(cluster, topic, TYPE_PRODUCE, granularity, range, null);

        CompareResult result = ConsumptionStatPlanner.buildCompareResult(
                cluster, topic, consume.getGranularity(),
                consume.getFrom(), consume.getTo(), consume.getBuckets(),
                consume.getTotals(), produce.getTotals(),
                consume.getGrandTotal(), produce.getGrandTotal(), consume.getGroups());
        return result.toMap();
    }

    /**
     * 按分区拆解（实时快照）：各分区的起始/最新位点、存量消息数；指定消费者组时附带已提交位点与积压。
     */
    public Map<String, Object> partitionBreakdown(String cluster, String topic, String group) throws Exception {
        return statSource.getTopicPartitionOffsets(cluster, topic, group);
    }

    /**
     * 消费量骤降检测。
     *
     * <p>以「最近一个完整小时」为检测点，与其之前 {@code baselineHours} 个小时的均值比较：
     * 降幅达到阈值、且基线量不低于最小样本量时判定为「骤降」。检测点在窗口内无记录按 0 计
     * （消费完全停止属于最典型的骤降），但基线有效小时数不足 2 时只报「数据不足」。
     *
     * @param topic        仅检测指定 Topic；为空时扫描该集群统计范围内的全部 Topic
     * @param groups       仅检测指定消费者组；为空时不过滤
     * @param baselineHours 基线窗口小时数（1~48，默认 6）
     * @param threshold    降幅阈值（0~1，默认 0.5 表示下降 50%）
     * @param minBaseline  基线均值下限（条/小时，默认 100），低于该值不做判断
     */
    public Map<String, Object> declineReport(String cluster, String topic, List<String> groups,
                                             Integer baselineHours, Double threshold, Long minBaseline) {
        Set<String> groupFilter = (groups == null || groups.isEmpty())
                ? null
                : groups.stream().filter(g -> g != null && !g.isBlank()).map(String::trim).collect(Collectors.toSet());

        // 检测点：最近一个完整小时（当前小时仍在累加，不参与判断）
        LocalDateTime now = LocalDateTime.now(clock);
        ConsumptionStatPlanner.DeclineWindow window = ConsumptionStatPlanner.declineWindow(now, baselineHours);
        List<HourlyRow> rows = consumerStatRepository
                .findByClusterNameAndStatHourGreaterThanEqualAndStatHourLessThanOrderByStatHourAsc(
                        cluster, window.from(), window.to()).stream()
                .filter(r -> topic == null || topic.isBlank() || topic.equals(r.getTopicName()))
                .filter(r -> groupFilter == null || groupFilter.contains(r.getGroupId()))
                .map(r -> new HourlyRow(r.getStatHour(), r.getTopicName(), r.getGroupId(),
                        r.getMsgCount(), null))
                .collect(Collectors.toList());

        DeclineReport report = ConsumptionStatPlanner.analyzeDecline(
                now, rows, cluster, topic, baselineHours, threshold, minBaseline);
        return report.toMap();
    }
}
