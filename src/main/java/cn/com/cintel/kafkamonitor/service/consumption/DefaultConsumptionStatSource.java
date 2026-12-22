package cn.com.cintel.kafkamonitor.service.consumption;

import cn.com.cintel.kafkamonitor.dto.ConsumerGroupInfo;
import cn.com.cintel.kafkamonitor.dto.TopicInfo;
import cn.com.cintel.kafkamonitor.repository.ConsumerHourlyStatRepository;
import cn.com.cintel.kafkamonitor.service.admin.ConsumerGroupModule;
import cn.com.cintel.kafkamonitor.service.admin.PartitionSnapshotReader;
import cn.com.cintel.kafkamonitor.service.admin.PartitionSnapshotReader.PartitionSnapshot;
import cn.com.cintel.kafkamonitor.service.admin.TelemetryModule;
import cn.com.cintel.kafkamonitor.service.admin.TopicModule;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 默认 typed 取数实现：只注入读 module，不依赖 {@code KafkaClusterManager}（facade）。
 *
 * <p>producers 的 Map 拆包在此集中完成；其余 module 已 typed 的返回直接委托透传。
 */
@Service
public class DefaultConsumptionStatSource implements ConsumptionStatSource {

    private final ConsumerGroupModule consumerGroupModule;
    private final TopicModule topicModule;
    private final TelemetryModule telemetryModule;
    private final PartitionSnapshotReader partitionSnapshotReader;
    private final ConsumerHourlyStatRepository consumerStatRepository;
    private final Clock clock;

    @Autowired
    public DefaultConsumptionStatSource(ConsumerGroupModule consumerGroupModule,
                                        TopicModule topicModule,
                                        TelemetryModule telemetryModule,
                                        PartitionSnapshotReader partitionSnapshotReader,
                                        ConsumerHourlyStatRepository consumerStatRepository) {
        this(consumerGroupModule, topicModule, telemetryModule, partitionSnapshotReader,
                consumerStatRepository, Clock.systemDefaultZone());
    }

    /** 测试入口：注入固定 Clock，使骤降检测点可断言（不连 Kafka/DB 逻辑在此实现）。 */
    public DefaultConsumptionStatSource(ConsumerGroupModule consumerGroupModule,
                                        TopicModule topicModule,
                                        TelemetryModule telemetryModule,
                                        PartitionSnapshotReader partitionSnapshotReader,
                                        ConsumerHourlyStatRepository consumerStatRepository,
                                        Clock clock) {
        this.consumerGroupModule = consumerGroupModule;
        this.topicModule = topicModule;
        this.telemetryModule = telemetryModule;
        this.partitionSnapshotReader = partitionSnapshotReader;
        this.consumerStatRepository = consumerStatRepository;
        this.clock = clock;
    }

    @Override
    public List<TopicInfo> listTopics(String cluster) {
        return topicModule.listTopics(cluster, false);
    }

    @Override
    public List<OffsetSample> listConsumerOffsetSamples(String cluster) {
        List<ConsumerGroupInfo> groups = consumerGroupModule.listConsumerGroupsWithOffsets(cluster);
        List<OffsetSample> samples = new ArrayList<>();
        if (groups == null) {
            return samples;
        }
        for (ConsumerGroupInfo g : groups) {
            if (g.getGroupId() == null || g.getOffsets() == null) {
                continue;
            }
            for (ConsumerGroupInfo.TopicOffsetInfo o : g.getOffsets()) {
                if (o.getTopic() == null) {
                    continue;
                }
                samples.add(new OffsetSample(g.getGroupId(), o.getTopic(), o.getPartition(),
                        o.getCurrentOffset(), o.getLogEndOffset(), o.getLag()));
            }
        }
        return samples;
    }

    @Override
    public Map<String, Long> getTopicEndOffsetsForTopics(String cluster, Collection<String> topics) {
        return topicModule.getTopicEndOffsetsForTopics(cluster, topics);
    }

    @Override
    public List<ProducerCount> getTopicProducers(String cluster, String topic) {
        Map<String, Object> res = telemetryModule.getTopicProducers(cluster, topic);
        Object listObj = res == null ? null : res.get("producers");
        if (!(listObj instanceof List<?> list)) {
            return null; // 未知：采集侧按原语义记 -1
        }
        List<ProducerCount> producers = new ArrayList<>();
        for (Object o : list) {
            if (!(o instanceof Map<?, ?> m)) {
                continue;
            }
            Object producerId = m.get("producerId");
            if (producerId == null) {
                continue;
            }
            producers.add(new ProducerCount(
                    longVal(producerId),
                    intVal(m.get("partition")),
                    intVal(m.get("producerEpoch")),
                    longVal(m.get("lastSequence")),
                    longVal(m.get("lastTimestamp")),
                    m.get("coordinatorEpoch") == null ? null : intVal(m.get("coordinatorEpoch")),
                    m.get("currentTxnStartOffset") == null ? null : longVal(m.get("currentTxnStartOffset"))));
        }
        return producers;
    }

    @Override
    public List<PartitionSnapshot> describePartitionSnapshots(String cluster, String topic) throws Exception {
        return partitionSnapshotReader.describe(cluster, List.of(topic));
    }

    @Override
    public Map<String, Object> getTopicPartitionOffsets(String cluster, String topic, String group) throws Exception {
        return topicModule.getTopicPartitionOffsets(cluster, topic, group);
    }

    @Override
    public List<DeclineHit> declineHits(String cluster, String topic, List<String> groups,
                                        Integer baselineHours, Double threshold, Long minBaseline) {
        Set<String> groupFilter = (groups == null || groups.isEmpty())
                ? null
                : groups.stream().filter(g -> g != null && !g.isBlank())
                        .map(String::trim).collect(Collectors.toSet());
        LocalDateTime now = LocalDateTime.now(clock);
        ConsumptionStatPlanner.DeclineWindow window = ConsumptionStatPlanner.declineWindow(now, baselineHours);
        List<ConsumptionStatPlanner.HourlyRow> rows = consumerStatRepository
                .findByClusterNameAndStatHourGreaterThanEqualAndStatHourLessThanOrderByStatHourAsc(
                        cluster, window.from(), window.to()).stream()
                .filter(r -> topic == null || topic.isBlank() || topic.equals(r.getTopicName()))
                .filter(r -> groupFilter == null || groupFilter.contains(r.getGroupId()))
                .map(r -> new ConsumptionStatPlanner.HourlyRow(r.getStatHour(), r.getTopicName(),
                        r.getGroupId(), r.getMsgCount(), null))
                .collect(Collectors.toList());
        DeclineReport report = ConsumptionStatPlanner.analyzeDecline(
                now, rows, cluster, topic, baselineHours, threshold, minBaseline);
        return report.items(); // analyzeDecline 已按 status==HIT 过滤
    }

    private static long longVal(Object v) {
        return v instanceof Number n ? n.longValue() : 0L;
    }

    private static int intVal(Object v) {
        return v instanceof Number n ? n.intValue() : 0;
    }
}
