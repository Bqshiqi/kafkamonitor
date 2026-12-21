package cn.com.cintel.kafkamonitor.metrics;

import cn.com.cintel.kafkamonitor.entity.MetricsSnapshot;
import cn.com.cintel.kafkamonitor.repository.MetricsSnapshotRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.Collections;
import java.util.List;

/**
 * 指标快照统一读取入口：把 latest / range / windowMax / 大于阈值的聚合算法集中到一处，
 * reader 不再手写直读逻辑与裸字符串。
 *
 * <p>不引入 {@code Clock} / {@code now}，时间窗口由调用方传入；不做进程内缓存。
 */
@Service
public class MetricsSnapshotStore {

    private static final Logger log = LoggerFactory.getLogger(MetricsSnapshotStore.class);

    private final MetricsSnapshotRepository repository;

    public MetricsSnapshotStore(MetricsSnapshotRepository repository) {
        this.repository = repository;
    }

    /** 最近一次值；保留 null 表示「无数据」，供需要区分缺失的调用方使用。 */
    public Double latestDoubleOrNull(String cluster, String type, String key) {
        try {
            MetricsSnapshot s = repository
                    .findFirstByClusterNameAndMetricTypeAndMetricKeyOrderByRecordedAtDesc(cluster, type, key);
            return s == null ? null : s.getMetricValue();
        } catch (Exception e) {
            log.debug("读取指标 {}/{} 失败: {}", type, key, e.getMessage());
            return null;
        }
    }

    public double latestDouble(String cluster, String type, String key) {
        Double v = latestDoubleOrNull(cluster, type, key);
        return v == null ? 0.0 : v;
    }

    public long latestLong(String cluster, String type, String key) {
        Double v = latestDoubleOrNull(cluster, type, key);
        return v == null ? 0L : v.longValue();
    }

    public int latestInt(String cluster, String type, String key) {
        Double v = latestDoubleOrNull(cluster, type, key);
        return v == null ? 0 : v.intValue();
    }

    /**
     * 时间范围内的明细。key 为 null 表示不限定维度键（按 cluster + type 取全部）。
     */
    public List<MetricsSnapshot> range(String cluster, String type, String key,
                                       LocalDateTime from, LocalDateTime to) {
        try {
            if (key == null) {
                return repository
                        .findByClusterNameAndMetricTypeAndRecordedAtBetweenOrderByRecordedAtAsc(
                                cluster, type, from, to);
            }
            return repository
                    .findByClusterNameAndMetricTypeAndMetricKeyAndRecordedAtBetweenOrderByRecordedAtAsc(
                            cluster, type, key, from, to);
        } catch (Exception e) {
            log.debug("读取指标窗口 {}/{} 失败: {}", type, key, e.getMessage());
            return Collections.emptyList();
        }
    }

    /** 窗口内最大值；无数据返回 0。 */
    public double windowMax(String cluster, String type, String key,
                            LocalDateTime from, LocalDateTime to) {
        double max = 0.0;
        for (MetricsSnapshot s : range(cluster, type, key, from, to)) {
            Double v = s.getMetricValue();
            if (v != null) {
                max = Math.max(max, v);
            }
        }
        return max;
    }

    /** 窗口内「值大于阈值」的稀疏记录（如重平衡事件），仍由 repository 在其内部过滤。 */
    public List<MetricsSnapshot> greaterThanRange(String cluster, String type, double threshold,
                                                  LocalDateTime from, LocalDateTime to) {
        try {
            return repository
                    .findByClusterNameAndMetricTypeAndMetricValueGreaterThanAndRecordedAtBetweenOrderByRecordedAtAsc(
                            cluster, type, threshold, from, to);
        } catch (Exception e) {
            log.debug("读取指标窗口 {}/>{} 失败: {}", type, threshold, e.getMessage());
            return Collections.emptyList();
        }
    }
}
