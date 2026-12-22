package cn.com.cintel.kafkamonitor.service.consumption;

import cn.com.cintel.kafkamonitor.dto.TopicInfo;
import cn.com.cintel.kafkamonitor.service.admin.PartitionSnapshotReader.PartitionSnapshot;

import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * 消费统计的 typed 取数 seam。
 *
 * <p>覆盖 {@code ConsumptionStatService} 与 {@code ConsumptionStatCollectorService}
 * 的全部 Kafka 侧取数；实现只委托读 module，不注入 {@code KafkaClusterManager}
 * （与 ADR-0012 的 {@code ClusterReadPort} 同构）。取数结果的解码/降级收口在实现内，
 * 业务服务不再接触裸 Map 的 producers 拆包。
 */
public interface ConsumptionStatSource {

    /** 集群实时 Topic 列表（typed，已由 TopicModule 过滤内部 Topic）。 */
    List<TopicInfo> listTopics(String cluster);

    /** 消费者组位点样本：展平 group × topic-partition，供采集侧按分区求增量。 */
    List<OffsetSample> listConsumerOffsetSamples(String cluster);

    /** 指定 Topic 的 log end offset 之和（topic → 分区 end offset 之和）。 */
    Map<String, Long> getTopicEndOffsetsForTopics(String cluster, Collection<String> topics);

    /**
     * 活跃生产者 typed 行；原始 producers 缺失/结构异常时返回 {@code null} 表示「未知」，
     * 由采集侧按原语义记为 -1。
     */
    List<ProducerCount> getTopicProducers(String cluster, String topic);

    /** 分区位点快照（7 字段 typed record，复用 PartitionSnapshotReader）。 */
    List<PartitionSnapshot> describePartitionSnapshots(String cluster, String topic) throws Exception;

    /** 按分区拆解的完整 Map（含 committedOffset / lag）；契约不变，仅做委托透传。 */
    Map<String, Object> getTopicPartitionOffsets(String cluster, String topic, String group) throws Exception;

    /**
     * 消费量骤降的 typed 命中列表（仅 status==HIT），供告警引擎按 typed 契约评估。
     *
     * <p>参数与 {@code declineReport} 一致；复用 {@link ConsumptionStatPlanner#analyzeDecline}，
     * 不把 typed 再转 Map 拆包。Controller 侧 Map 契约由 {@code declineReport} 原样保留。
     */
    List<DeclineHit> declineHits(String cluster, String topic, List<String> groups,
                                 Integer baselineHours, Double threshold, Long minBaseline);
}
