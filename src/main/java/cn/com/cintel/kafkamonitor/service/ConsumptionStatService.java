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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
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

    /** 小时粒度最大查询跨度（7 天） */
    private static final int MAX_HOUR_RANGE = 168;
    /** 天粒度最大查询跨度（保留期 7 天） */
    private static final int MAX_DAY_RANGE = 7;

    private static final DateTimeFormatter HOUR_LABEL = DateTimeFormatter.ofPattern("MM-dd HH:00");
    private static final DateTimeFormatter DAY_LABEL = DateTimeFormatter.ofPattern("yyyy-MM-dd");

    private static final String PRODUCE_SERIES_NAME = "生产量";

    private final ConsumerStatTopicRepository statTopicRepository;
    private final ConsumerHourlyStatRepository consumerStatRepository;
    private final ProduceHourlyStatRepository produceStatRepository;
    private final TopicRecordRepository topicRecordRepository;
    private final KafkaClusterManager clusterManager;

    public ConsumptionStatService(ConsumerStatTopicRepository statTopicRepository,
                                  ConsumerHourlyStatRepository consumerStatRepository,
                                  ProduceHourlyStatRepository produceStatRepository,
                                  TopicRecordRepository topicRecordRepository,
                                  KafkaClusterManager clusterManager) {
        this.statTopicRepository = statTopicRepository;
        this.consumerStatRepository = consumerStatRepository;
        this.produceStatRepository = produceStatRepository;
        this.topicRecordRepository = topicRecordRepository;
        this.clusterManager = clusterManager;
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

    /** 覆盖式更新统计范围配置：全量替换该集群的配置行 */
    @Transactional
    public ConsumptionStatConfigView updateConfig(String cluster, ConsumptionStatConfigView body, String updatedBy) {
        statTopicRepository.deleteByClusterName(cluster);
        LocalDateTime now = LocalDateTime.now();
        boolean all = body != null && ConsumptionStatConfigView.MODE_ALL.equalsIgnoreCase(body.getMode());
        if (all) {
            statTopicRepository.save(ConsumerStatTopic.builder()
                    .clusterName(cluster)
                    .topicName(ConsumerStatTopic.WILDCARD)
                    .enabled(true)
                    .updatedBy(updatedBy)
                    .updatedAt(now)
                    .build());
        } else if (body != null && body.getTopics() != null) {
            Set<String> names = body.getTopics().stream()
                    .filter(t -> t != null && !t.isBlank())
                    .map(String::trim)
                    .filter(t -> !ConsumerStatTopic.WILDCARD.equals(t))
                    .collect(Collectors.toCollection(LinkedHashSet::new));
            for (String t : names) {
                statTopicRepository.save(ConsumerStatTopic.builder()
                        .clusterName(cluster)
                        .topicName(t)
                        .enabled(true)
                        .updatedBy(updatedBy)
                        .updatedAt(now)
                        .build());
            }
        }
        return getConfig(cluster);
    }

    /**
     * 候选 Topic 列表（配置弹窗勾选用）。
     * 优先从集群实时拉取（同时刷新 topic_record），失败时回退到数据库记录。
     */
    public List<String> listCandidateTopics(String cluster) {
        try {
            List<TopicInfo> live = clusterManager.listTopics(cluster, false);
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
        boolean byDay = GRAN_DAY.equalsIgnoreCase(granularity);
        int r = (range == null || range <= 0) ? (byDay ? MAX_DAY_RANGE : 24) : range;
        r = Math.max(1, Math.min(r, byDay ? MAX_DAY_RANGE : MAX_HOUR_RANGE));

        // 1. 生成时间桶（连续，便于前端按时间轴对齐）
        List<LocalDateTime> bucketTimes = new ArrayList<>();
        LocalDateTime from;
        LocalDateTime to;
        if (byDay) {
            LocalDate end = LocalDate.now();
            LocalDate start = end.minusDays(r - 1L);
            for (int i = 0; i < r; i++) {
                bucketTimes.add(start.plusDays(i).atStartOfDay());
            }
            from = start.atStartOfDay();
            to = end.plusDays(1).atStartOfDay();
        } else {
            LocalDateTime endHour = LocalDateTime.now().withMinute(0).withSecond(0).withNano(0);
            for (int i = r - 1; i >= 0; i--) {
                bucketTimes.add(endHour.minusHours(i));
            }
            from = bucketTimes.get(0);
            to = endHour.plusHours(1);
        }

        Map<LocalDateTime, Integer> index = new HashMap<>();
        for (int i = 0; i < bucketTimes.size(); i++) {
            index.put(bucketTimes.get(i), i);
        }
        Function<LocalDateTime, LocalDateTime> keyOf = byDay
                ? t -> t.toLocalDate().atStartOfDay()
                : t -> t.withMinute(0).withSecond(0).withNano(0);

        List<String> buckets = bucketTimes.stream()
                .map(t -> byDay ? t.format(DAY_LABEL) : t.format(HOUR_LABEL))
                .collect(Collectors.toList());

        long[] totals = new long[bucketTimes.size()];
        List<ConsumptionStatSeries> series = new ArrayList<>();
        List<String> groupNames = new ArrayList<>();
        Double avgActiveProducers = null;

        if (isProduce) {
            Long[] values = new Long[bucketTimes.size()];
            List<Integer> producerCounts = new ArrayList<>();
            List<ProduceHourlyStat> rows = produceStatRepository
                    .findByClusterNameAndTopicNameAndStatHourGreaterThanEqualAndStatHourLessThanOrderByStatHourAsc(
                            cluster, topic, from, to);
            for (ProduceHourlyStat row : rows) {
                Integer idx = index.get(keyOf.apply(row.getStatHour()));
                if (idx == null) continue;
                long v = row.getMsgCount() == null ? 0L : row.getMsgCount();
                values[idx] = (values[idx] == null ? 0L : values[idx]) + v;
                totals[idx] += v;
                if (row.getActiveProducers() != null && row.getActiveProducers() >= 0) {
                    producerCounts.add(row.getActiveProducers());
                }
            }
            long total = sumNonNull(values);
            series.add(ConsumptionStatSeries.builder()
                    .name(PRODUCE_SERIES_NAME)
                    .values(Arrays.asList(values))
                    .total(total)
                    .build());
            if (!producerCounts.isEmpty()) {
                avgActiveProducers = producerCounts.stream().mapToInt(Integer::intValue).average().orElse(0d);
            }
        } else {
            Map<String, Long[]> seriesMap = new HashMap<>();
            Set<String> seenGroups = new TreeSet<>();
            List<ConsumerHourlyStat> rows = consumerStatRepository
                    .findByClusterNameAndTopicNameAndStatHourGreaterThanEqualAndStatHourLessThanOrderByStatHourAsc(
                            cluster, topic, from, to);
            for (ConsumerHourlyStat row : rows) {
                Integer idx = index.get(keyOf.apply(row.getStatHour()));
                if (idx == null) continue;
                String g = row.getGroupId();
                if (g == null) continue;
                seenGroups.add(g);
                long v = row.getMsgCount() == null ? 0L : row.getMsgCount();
                Long[] arr = seriesMap.computeIfAbsent(g, k -> new Long[bucketTimes.size()]);
                arr[idx] = (arr[idx] == null ? 0L : arr[idx]) + v;
                totals[idx] += v;
            }
            groupNames.addAll(seenGroups);

            Set<String> filter = (groups == null || groups.isEmpty())
                    ? null
                    : groups.stream().filter(s -> s != null && !s.isBlank()).collect(Collectors.toSet());

            series = seriesMap.entrySet().stream()
                    .filter(e -> filter == null || filter.contains(e.getKey()))
                    .map(e -> ConsumptionStatSeries.builder()
                            .name(e.getKey())
                            .values(Arrays.asList(e.getValue()))
                            .total(sumNonNull(e.getValue()))
                            .build())
                    .sorted(Comparator.comparing(ConsumptionStatSeries::getTotal,
                            Comparator.nullsLast(Comparator.reverseOrder()))
                            .thenComparing(ConsumptionStatSeries::getName))
                    .collect(Collectors.toList());

            // 有组过滤时，合计与时间桶合计需按过滤后的序列重算，避免与展示不一致
            if (filter != null) {
                long[] filteredTotals = new long[bucketTimes.size()];
                for (ConsumptionStatSeries s : series) {
                    List<Long> vs = s.getValues();
                    for (int i = 0; i < filteredTotals.length && i < vs.size(); i++) {
                        Long v = vs.get(i);
                        if (v != null) filteredTotals[i] += v;
                    }
                }
                totals = filteredTotals;
            }
        }

        long grandTotal = 0;
        for (long v : totals) grandTotal += v;

        return ConsumptionStatResult.builder()
                .clusterName(cluster)
                .topicName(topic)
                .type(isProduce ? TYPE_PRODUCE : TYPE_CONSUME)
                .granularity(byDay ? GRAN_DAY : GRAN_HOUR)
                .from(from)
                .to(to)
                .buckets(buckets)
                .totals(Arrays.stream(totals).boxed().collect(Collectors.toList()))
                .grandTotal(grandTotal)
                .series(series)
                .groups(groupNames)
                .avgActiveProducers(avgActiveProducers)
                .build();
    }

    private static long sumNonNull(Long[] values) {
        long sum = 0;
        for (Long v : values) {
            if (v != null) sum += v;
        }
        return sum;
    }
}
