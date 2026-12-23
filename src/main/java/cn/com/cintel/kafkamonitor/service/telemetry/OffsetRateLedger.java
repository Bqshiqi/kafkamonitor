package cn.com.cintel.kafkamonitor.service.telemetry;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 速率采样账本（纯 Java，无 Spring / DB / Kafka 依赖）：统一 key 拼接、首采哨兵、
 * delta/归一化与 alive 清理；复用 {@link OffsetRateCalculator} 保持逐行计算语义。
 *
 * <p>typed 前缀与 MetricsCatalog 的 metricKey 前缀（topic- / group-）相互独立：
 * 此处仅用于进程内 offset 基线缓存，避免与落库维度键混淆。
 */
public final class OffsetRateLedger {

    /** 速率采样命名空间：typed 前缀替代裸字符串。 */
    public enum Kind {
        PRODUCE("topic:"),
        CONSUME("group:");

        private final String prefix;

        Kind(String prefix) {
            this.prefix = prefix;
        }

        public String prefix() {
            return prefix;
        }
    }

    /** 首采哨兵：previous 传 -1，delta 归 0。 */
    private static final long FIRST_SAMPLE_SENTINEL = -1L;

    /** 单条速率结果。 */
    public record SampleResult(String name, double rate, boolean firstSample) {
    }

    /** 一轮采样结果：逐项 rate、汇总 totalRate 与清理条数 evicted。 */
    public record RoundResult(List<SampleResult> samples, double totalRate, int evicted) {
    }

    /** offset 快照（上次的值 + 时间）。 */
    private record OffsetSnapshot(long value, LocalDateTime time) {
    }

    private final Map<String, OffsetSnapshot> offsetCache = new ConcurrentHashMap<>();

    /** 统一缓存 key 拼接：prefix + clusterName + ":" + name。 */
    public static String key(Kind kind, String clusterName, String name) {
        return kind.prefix() + clusterName + ":" + name;
    }

    /**
     * 采样一个命名空间并刷新基线；采集失败（offsets 为空）时跳过 alive 清理，
     * 防止把有效基线一次性清空。
     */
    public RoundResult sample(Kind kind, String clusterName, Map<String, Long> offsets, LocalDateTime now) {
        String keyPrefix = kind.prefix() + clusterName + ":";
        Set<String> alive = new HashSet<>();
        List<SampleResult> results = new ArrayList<>();
        double totalRate = 0;
        for (Map.Entry<String, Long> entry : offsets.entrySet()) {
            String name = entry.getKey();
            long currentOffset = entry.getValue();
            String cacheKey = key(kind, clusterName, name);
            alive.add(cacheKey);

            OffsetSnapshot prev = offsetCache.put(cacheKey, new OffsetSnapshot(currentOffset, now));
            double rate;
            if (prev == null) {
                rate = OffsetRateCalculator.delta(currentOffset, FIRST_SAMPLE_SENTINEL);
            } else {
                // delta 已内含 offset 回退（topic 删除重建、compact）归 0 的保护
                long delta = OffsetRateCalculator.delta(currentOffset, prev.value());
                rate = OffsetRateCalculator.normalizeRate(delta, prev.time(), now);
            }
            results.add(new SampleResult(name, rate, prev == null));
            totalRate += rate;
        }
        int evicted = 0;
        if (!offsets.isEmpty()) {
            Iterator<String> it = offsetCache.keySet().iterator();
            while (it.hasNext()) {
                String k = it.next();
                if (k.startsWith(keyPrefix) && !alive.contains(k)) {
                    it.remove();
                    evicted++;
                }
            }
        }
        return new RoundResult(List.copyOf(results), totalRate, evicted);
    }
}
