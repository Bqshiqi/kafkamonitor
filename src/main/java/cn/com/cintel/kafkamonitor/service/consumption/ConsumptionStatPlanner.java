package cn.com.cintel.kafkamonitor.service.consumption;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * 消费统计的纯计算规划器：时间桶生成、序列组装/排序、骤降判定与增量计算。
 *
 * <p>仅依赖 {@code java.util} / {@code java.time} 与同包的 typed DTO；不触碰 Kafka、
 * Admin、DB、Spring 或真实时钟（时间一律由调用方传入 {@link LocalDateTime}），
 * 配合 ADR-0013 的 OpsPlanner 形成同构的「取数 seam + 纯规划器」结构。
 */
public final class ConsumptionStatPlanner {

    private ConsumptionStatPlanner() {
    }

    public static final String GRAN_HOUR = "HOUR";
    public static final String GRAN_DAY = "DAY";
    public static final String STATUS_HIT = "HIT";
    public static final String STATUS_NORMAL = "NORMAL";
    public static final String STATUS_INSUFFICIENT = "INSUFFICIENT";

    /** 小时粒度最大查询跨度（7 天） */
    public static final int MAX_HOUR_RANGE = 168;
    /** 天粒度最大查询跨度（保留期 7 天） */
    public static final int MAX_DAY_RANGE = 7;

    /** 骤降检测默认基线窗口（小时） */
    public static final int DEFAULT_DROP_BASELINE_HOURS = 6;
    /** 骤降检测默认阈值（降幅 50%） */
    public static final double DEFAULT_DROP_THRESHOLD = 0.5;
    /** 骤降检测默认最小基线量（条/小时） */
    public static final long DEFAULT_DROP_MIN_BASELINE = 100L;
    /** 允许的最大基线窗口（48 小时） */
    public static final int MAX_DROP_BASELINE_HOURS = 48;

    private static final DateTimeFormatter HOUR_LABEL = DateTimeFormatter.ofPattern("MM-dd HH:00");
    private static final DateTimeFormatter DAY_LABEL = DateTimeFormatter.ofPattern("yyyy-MM-dd");

    /** 规划器输入行：调用方从 entity 解包后的 typed 小时数据。 */
    public record HourlyRow(LocalDateTime statHour, String topic, String groupId,
                            Long msgCount, Integer activeProducers) {
    }

    /** 时间桶计划：连续桶时间、展示标签与查询区间。 */
    public record BucketPlan(LocalDateTime from, LocalDateTime to, List<LocalDateTime> times,
                             List<String> labels, boolean byDay) {
    }

    /** 单条序列。 */
    public record SeriesPoint(String name, List<Long> values, long total) {
    }

    public record ProduceAggregate(List<SeriesPoint> series, long[] totals, Double avgActiveProducers) {
    }

    public record ConsumeAggregate(List<SeriesPoint> series, long[] totals, List<String> groupNames) {
    }

    /** 骤降检测的查询窗口（检测点 = 最近一个完整小时）。 */
    public record DeclineWindow(LocalDateTime detectHour, LocalDateTime from, LocalDateTime to, int hours) {
    }

    // ==================================================================
    // 时间桶
    // ==================================================================

    /** 生成连续时间桶；range 的默认值与上限裁剪与原 query 完全一致。 */
    public static BucketPlan generateBuckets(LocalDateTime now, String granularity, Integer range) {
        boolean byDay = GRAN_DAY.equalsIgnoreCase(granularity);
        int r = (range == null || range <= 0) ? (byDay ? MAX_DAY_RANGE : 24) : range;
        r = Math.max(1, Math.min(r, byDay ? MAX_DAY_RANGE : MAX_HOUR_RANGE));

        List<LocalDateTime> times = new ArrayList<>();
        LocalDateTime from;
        LocalDateTime to;
        if (byDay) {
            LocalDate end = now.toLocalDate();
            LocalDate start = end.minusDays(r - 1L);
            for (int i = 0; i < r; i++) {
                times.add(start.plusDays(i).atStartOfDay());
            }
            from = start.atStartOfDay();
            to = end.plusDays(1).atStartOfDay();
        } else {
            LocalDateTime endHour = now.withMinute(0).withSecond(0).withNano(0);
            for (int i = r - 1; i >= 0; i--) {
                times.add(endHour.minusHours(i));
            }
            from = times.get(0);
            to = endHour.plusHours(1);
        }

        List<String> labels = times.stream()
                .map(t -> byDay ? t.format(DAY_LABEL) : t.format(HOUR_LABEL))
                .collect(Collectors.toList());
        return new BucketPlan(from, to, times, labels, byDay);
    }

    private static Map<LocalDateTime, Integer> indexOf(List<LocalDateTime> times) {
        Map<LocalDateTime, Integer> index = new HashMap<>();
        for (int i = 0; i < times.size(); i++) {
            index.put(times.get(i), i);
        }
        return index;
    }

    private static LocalDateTime keyOf(LocalDateTime t, boolean byDay) {
        return byDay ? t.toLocalDate().atStartOfDay() : t.withMinute(0).withSecond(0).withNano(0);
    }

    public static long sumNonNull(Long[] values) {
        long sum = 0;
        for (Long v : values) {
            if (v != null) {
                sum += v;
            }
        }
        return sum;
    }

    // ==================================================================
    // 序列组装
    // ==================================================================

    /** 生产序列：按桶聚合，统计有效活跃生产者均值。 */
    public static ProduceAggregate aggregateProduce(List<HourlyRow> rows, BucketPlan plan, String seriesName) {
        Map<LocalDateTime, Integer> index = indexOf(plan.times());
        Long[] values = new Long[plan.times().size()];
        long[] totals = new long[plan.times().size()];
        List<Integer> producerCounts = new ArrayList<>();
        for (HourlyRow row : rows) {
            Integer idx = index.get(keyOf(row.statHour(), plan.byDay()));
            if (idx == null) {
                continue;
            }
            long v = row.msgCount() == null ? 0L : row.msgCount();
            values[idx] = (values[idx] == null ? 0L : values[idx]) + v;
            totals[idx] += v;
            if (row.activeProducers() != null && row.activeProducers() >= 0) {
                producerCounts.add(row.activeProducers());
            }
        }
        long total = sumNonNull(values);
        List<SeriesPoint> series = List.of(new SeriesPoint(seriesName, Arrays.asList(values), total));
        Double avg = producerCounts.isEmpty()
                ? null
                : producerCounts.stream().mapToInt(Integer::intValue).average().orElse(0d);
        return new ProduceAggregate(series, totals, avg);
    }

    /** 消费序列：按组聚合并按合计降序/名称排序；有组过滤时按过滤后序列重算合计。 */
    public static ConsumeAggregate aggregateConsume(List<HourlyRow> rows, BucketPlan plan, Set<String> filter) {
        Map<LocalDateTime, Integer> index = indexOf(plan.times());
        int n = plan.times().size();
        Map<String, Long[]> seriesMap = new HashMap<>();
        Set<String> seenGroups = new TreeSet<>();
        long[] totals = new long[n];
        for (HourlyRow row : rows) {
            Integer idx = index.get(keyOf(row.statHour(), plan.byDay()));
            if (idx == null) {
                continue;
            }
            String group = row.groupId();
            if (group == null) {
                continue;
            }
            seenGroups.add(group);
            long v = row.msgCount() == null ? 0L : row.msgCount();
            Long[] arr = seriesMap.computeIfAbsent(group, k -> new Long[n]);
            arr[idx] = (arr[idx] == null ? 0L : arr[idx]) + v;
            totals[idx] += v;
        }
        List<String> groupNames = new ArrayList<>(seenGroups);
        List<SeriesPoint> series = seriesMap.entrySet().stream()
                .filter(e -> filter == null || filter.contains(e.getKey()))
                .map(e -> new SeriesPoint(e.getKey(), Arrays.asList(e.getValue()), sumNonNull(e.getValue())))
                .sorted(Comparator.comparingLong(SeriesPoint::total).reversed().thenComparing(SeriesPoint::name))
                .collect(Collectors.toList());

        if (filter != null) {
            long[] filtered = new long[n];
            for (SeriesPoint s : series) {
                List<Long> vs = s.values();
                for (int i = 0; i < filtered.length && i < vs.size(); i++) {
                    Long v = vs.get(i);
                    if (v != null) {
                        filtered[i] += v;
                    }
                }
            }
            totals = filtered;
        }
        return new ConsumeAggregate(series, totals, groupNames);
    }

    // ==================================================================
    // 增量
    // ==================================================================

    /** 位点增量：负增量（重置/重建）与相等一律按 0 处理。 */
    public static long delta(long current, long previous) {
        long d = current - previous;
        return d > 0 ? d : 0L;
    }

    // ==================================================================
    // 骤降判定
    // ==================================================================

    private static int clampHours(Integer baselineHours) {
        return baselineHours == null
                ? DEFAULT_DROP_BASELINE_HOURS
                : Math.max(1, Math.min(baselineHours, MAX_DROP_BASELINE_HOURS));
    }

    /** 查询窗口：检测点为最近一个完整小时，向前取 hours 个基线小时。 */
    public static DeclineWindow declineWindow(LocalDateTime now, Integer baselineHours) {
        int hours = clampHours(baselineHours);
        LocalDateTime detectHour = now.withMinute(0).withSecond(0).withNano(0).minusHours(1);
        LocalDateTime from = detectHour.minusHours(hours);
        LocalDateTime to = detectHour.plusHours(1);
        return new DeclineWindow(detectHour, from, to, hours);
    }

    /**
     * 骤降检测：小时桶聚合 → 基线均值/降幅/状态判定 → 按降幅排序并过滤 HIT。
     * 输入为已按 scope（topic/group）过滤的 typed 行，阈值/最小基线在此裁剪。
     */
    public static DeclineReport analyzeDecline(LocalDateTime now, List<HourlyRow> rows,
                                               String cluster, String topic,
                                               Integer baselineHours, Double threshold, Long minBaseline) {
        int hours = clampHours(baselineHours);
        double th = threshold == null ? DEFAULT_DROP_THRESHOLD : Math.max(0.01, Math.min(threshold, 1.0));
        long minBase = minBaseline == null ? DEFAULT_DROP_MIN_BASELINE : Math.max(0L, minBaseline);
        DeclineWindow window = declineWindow(now, baselineHours);

        int bucketCount = hours + 1;
        Map<String, long[]> sums = new LinkedHashMap<>();
        Map<String, boolean[]> covered = new HashMap<>();
        for (HourlyRow row : rows) {
            if (row.topic() == null || row.groupId() == null) {
                continue;
            }
            int idx = (int) ChronoUnit.HOURS.between(window.from(), row.statHour());
            if (idx < 0 || idx >= bucketCount) {
                continue;
            }
            String key = row.topic() + '\u0001' + row.groupId();
            long[] values = sums.computeIfAbsent(key, k -> new long[bucketCount]);
            values[idx] += (row.msgCount() == null ? 0L : row.msgCount());
            covered.computeIfAbsent(key, k -> new boolean[bucketCount])[idx] = true;
        }

        List<DeclineHit> all = new ArrayList<>();
        for (Map.Entry<String, long[]> e : sums.entrySet()) {
            String[] parts = e.getKey().split("\u0001", 2);
            long[] values = e.getValue();
            boolean[] cov = covered.getOrDefault(e.getKey(), new boolean[bucketCount]);

            long baselineTotal = 0;
            int coveredHours = 0;
            for (int i = 0; i < hours; i++) {
                baselineTotal += values[i];
                if (cov[i]) {
                    coveredHours++;
                }
            }
            long current = values[hours];
            double baseline = baselineTotal / (double) hours;
            double drop = baseline > 0 ? (baseline - current) / baseline : 0d;
            if (drop < 0) {
                drop = 0;
            }

            String status;
            if (coveredHours < Math.min(2, hours) || baseline < minBase) {
                status = STATUS_INSUFFICIENT;
            } else if (drop >= th) {
                status = STATUS_HIT;
            } else {
                status = STATUS_NORMAL;
            }

            all.add(new DeclineHit(
                    parts.length > 0 ? parts[0] : null,
                    parts.length > 1 ? parts[1] : null,
                    current,
                    Math.round(baseline * 10) / 10.0,
                    Math.round(drop * 1000) / 10.0,
                    coveredHours,
                    cov[hours],
                    status));
        }
        all.sort(Comparator.comparingDouble(DeclineHit::dropPercent).reversed()
                .thenComparing(h -> String.valueOf(h.topicName()))
                .thenComparing(h -> String.valueOf(h.groupId())));

        List<DeclineHit> hits = all.stream()
                .filter(h -> STATUS_HIT.equals(h.status()))
                .collect(Collectors.toList());

        return new DeclineReport(cluster, topic,
                window.detectHour().format(HOUR_LABEL), window.from().format(HOUR_LABEL),
                hours, th, minBase, hits, all);
    }

    // ==================================================================
    // 对比结果打包
    // ==================================================================

    /** 把两次 query 的 typed 字段打包为 CompareResult（投影回 Map 由 DTO 负责）。 */
    public static CompareResult buildCompareResult(String cluster, String topic, String granularity,
                                                   LocalDateTime from, LocalDateTime to, List<String> buckets,
                                                   List<Long> consumeTotals, List<Long> produceTotals,
                                                   long consumeGrandTotal, long produceGrandTotal,
                                                   List<String> groups) {
        return new CompareResult(cluster, topic, granularity, from, to, buckets,
                consumeTotals, produceTotals, consumeGrandTotal, produceGrandTotal, groups);
    }
}
