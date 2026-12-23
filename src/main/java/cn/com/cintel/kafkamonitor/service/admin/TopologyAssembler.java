package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.dto.ConsumerGroupInfo;
import cn.com.cintel.kafkamonitor.dto.ConsumerGroupSummary;
import cn.com.cintel.kafkamonitor.dto.TopicInfo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 拓扑聚合纯函数：把 Topic 列表 + 消费者组列表投影为「拓扑图」与「Topic 概览」两个视图。
 * <p>
 * 不注入 Admin / Repository、不取数；取数由 facade 与 TopicModule 各自负责。
 * 两个视图共享一份 byTopic 聚合与 {@link ConsumerGroupSummary} 的 group 级口径，
 * 但各自保留原有降级语义与双 totalLag 口径
 * （拓扑按 group 的 groupLag 累加，概览按 link 的 tLag 累加，不合并为单一 lag）。
 */
@Component
public class TopologyAssembler {

    private static final Logger log = LoggerFactory.getLogger(TopologyAssembler.class);

    /** 单个消费者组按 Topic 聚合后的中间结构。 */
    private static class GroupAggregate {
        private String groupId;
        private String state;
        private String protocol;
        private int memberCount;
        private int topicCount;
        private long totalLag;
        private final List<TopicAggregate> topics = new ArrayList<>();
    }

    /** 单个消费者组在单个 Topic 上的聚合结果。 */
    private static class TopicAggregate {
        private String topic;
        private List<Integer> partitions;
        private int partitionCount;
        private long totalOffset;
        private long committedOffset;
        private long lag;
    }

    /** 单条 (group, topic) 连线的 typed 中间态，替代裸 Map 拼接。 */
    public record TopicLink(String topic, List<Integer> partitions, long totalOffset,
                            long committedOffset, long lag) {
        /** 组内 Topic 明细（拓扑 groups[].topics[]） */
        public Map<String, Object> toDetailMap() {
            Map<String, Object> td = new LinkedHashMap<>();
            td.put("topic", topic);
            td.put("partitions", partitions);
            td.put("partitionCount", partitions.size());
            td.put("totalOffset", totalOffset);
            td.put("committedOffset", committedOffset);
            td.put("lag", lag);
            return td;
        }

        /** 拓扑连线（拓扑 links[]） */
        public Map<String, Object> toLinkMap(String groupId) {
            Map<String, Object> link = new LinkedHashMap<>();
            link.put("topic", topic);
            link.put("group", groupId);
            link.put("partitions", partitions);
            link.put("partitionCount", partitions.size());
            link.put("totalOffset", totalOffset);
            link.put("committedOffset", committedOffset);
            link.put("lag", lag);
            return link;
        }
    }

    /** 概览视图中单个 Topic 的消费者条目（由 TopicLink + 组元数据构成）。 */
    public record TopicConsumer(String groupId, String state, int memberCount, TopicLink link) {
        public Map<String, Object> toMap() {
            Map<String, Object> c = new LinkedHashMap<>();
            c.put("groupId", groupId);
            c.put("state", state);
            c.put("memberCount", memberCount);
            c.put("partitionCount", link.partitions().size());
            c.put("partitions", link.partitions());
            c.put("totalOffset", link.totalOffset());
            c.put("committedOffset", link.committedOffset());
            c.put("lag", link.lag());
            return c;
        }
    }

    /** 概览视图中单个 Topic 的 typed 中间态；消费者列表与 totalLag 由 typed 字段派生。 */
    public record TopicOverviewNode(String name, boolean internal, int partitionCount,
                                    int replicationFactor, long totalMessages,
                                    List<Map<String, Object>> partitions,
                                    List<TopicConsumer> consumers) {
        /** 概览按匹配 link 累加的 totalLag（与拓扑按 group 汇总的口径并存的双 lag 语义） */
        public long totalLag() {
            long sum = 0;
            for (TopicConsumer c : consumers) {
                sum += c.link().lag();
            }
            return sum;
        }

        public boolean subscribed() {
            return !consumers.isEmpty();
        }

        public Map<String, Object> toDetailMap() {
            List<Map<String, Object>> consumerMaps = new ArrayList<>(consumers.size());
            for (TopicConsumer c : consumers) {
                consumerMaps.add(c.toMap());
            }
            Map<String, Object> tm = new LinkedHashMap<>();
            tm.put("name", name);
            tm.put("internal", internal);
            tm.put("partitionCount", partitionCount);
            tm.put("replicationFactor", replicationFactor);
            tm.put("totalMessages", totalMessages);
            tm.put("partitions", partitions);
            tm.put("consumerGroupCount", consumers.size());
            tm.put("totalLag", totalLag());
            tm.put("consumers", consumerMaps);
            return tm;
        }
    }

    private static TopicLink toTopicLink(GroupAggregate ga, TopicAggregate ta) {
        return new TopicLink(ta.topic, ta.partitions, ta.totalOffset, ta.committedOffset, ta.lag);
    }

    /**
     * 共享聚合：按消费者组、再按 Topic 汇总 total/committed/lag 与排序后的分区列表。
     * 单个组聚合失败（数据缺失/null）则跳过该组，不抛异常。
     */
    private List<GroupAggregate> aggregateByGroupAndTopic(List<ConsumerGroupInfo> groups) {
        List<GroupAggregate> result = new ArrayList<>();
        if (groups == null) {
            return result;
        }
        for (ConsumerGroupInfo g : groups) {
            try {
                ConsumerGroupSummary summary = ConsumerGroupSummary.from(g);
                GroupAggregate ga = new GroupAggregate();
                ga.groupId = g.getGroupId();
                ga.state = g.getState();
                ga.protocol = g.getProtocol();
                ga.memberCount = summary.memberCount();
                ga.topicCount = summary.topicCount();
                ga.totalLag = summary.totalLag();

                Map<String, List<ConsumerGroupInfo.TopicOffsetInfo>> byTopic = new LinkedHashMap<>();
                if (g.getOffsets() != null) {
                    for (ConsumerGroupInfo.TopicOffsetInfo o : g.getOffsets()) {
                        if (o == null) continue;
                        byTopic.computeIfAbsent(o.getTopic(), k -> new ArrayList<>()).add(o);
                    }
                }
                for (Map.Entry<String, List<ConsumerGroupInfo.TopicOffsetInfo>> entry : byTopic.entrySet()) {
                    long tTotal = 0, tCommitted = 0, tLag = 0;
                    List<Integer> partitions = new ArrayList<>();
                    for (ConsumerGroupInfo.TopicOffsetInfo o : entry.getValue()) {
                        tTotal += o.getLogEndOffset();
                        tCommitted += o.getCurrentOffset();
                        tLag += o.getLag();
                        partitions.add(o.getPartition());
                    }
                    Collections.sort(partitions);

                    TopicAggregate ta = new TopicAggregate();
                    ta.topic = entry.getKey();
                    ta.partitions = partitions;
                    ta.partitionCount = partitions.size();
                    ta.totalOffset = tTotal;
                    ta.committedOffset = tCommitted;
                    ta.lag = tLag;
                    ga.topics.add(ta);
                }
                result.add(ga);
            } catch (Exception e) {
                log.debug("拓扑聚合消费者组失败: {}", e.getMessage());
            }
        }
        return result;
    }

    /** 拓扑图视图：topics / groups / links / stats。 */
    public Map<String, Object> toTopology(List<TopicInfo> topics, List<ConsumerGroupInfo> groups) {
        Map<String, Object> result = new HashMap<>();

        List<Map<String, Object>> topicNodes = new ArrayList<>();
        try {
            if (topics != null) {
                for (TopicInfo t : topics) {
                    if (t == null) continue;
                    long totalOffset = TopicPartitionProjection.totalMessages(t.getPartitions());
                    int partitionCount = TopicPartitionProjection.partitionCount(t.getPartitions());
                    Map<String, Object> node = new LinkedHashMap<>();
                    node.put("name", t.getName());
                    node.put("internal", t.isInternal());
                    node.put("partitionCount", partitionCount);
                    node.put("totalOffset", totalOffset);
                    topicNodes.add(node);
                }
            }
        } catch (Exception e) {
            log.debug("拓扑图构建 Topic 节点失败: {}", e.getMessage());
        }

        List<Map<String, Object>> groupNodes = new ArrayList<>();
        List<Map<String, Object>> links = new ArrayList<>();
        long globalLag = 0;
        for (GroupAggregate ga : aggregateByGroupAndTopic(groups)) {
            long groupTotal = 0, groupCommitted = 0;
            long groupLag = ga.totalLag; // group 级口径：来自 ConsumerGroupSummary
            int groupPartitions = 0;
            List<Map<String, Object>> topicDetails = new ArrayList<>();
            for (TopicAggregate ta : ga.topics) {
                TopicLink link = toTopicLink(ga, ta);
                groupTotal += link.totalOffset();
                groupCommitted += link.committedOffset();
                groupPartitions += link.partitions().size();

                topicDetails.add(link.toDetailMap());
                links.add(link.toLinkMap(ga.groupId));
            }

            Map<String, Object> gn = new LinkedHashMap<>();
            gn.put("groupId", ga.groupId);
            gn.put("state", ga.state);
            gn.put("protocol", ga.protocol);
            gn.put("memberCount", ga.memberCount);
            gn.put("topicCount", ga.topicCount);
            gn.put("partitionCount", groupPartitions);
            gn.put("totalOffset", groupTotal);
            gn.put("committedOffset", groupCommitted);
            gn.put("lag", groupLag);
            gn.put("topics", topicDetails);
            groupNodes.add(gn);

            globalLag += groupLag;
        }

        Map<String, Object> stats = new LinkedHashMap<>();
        stats.put("topicCount", topicNodes.size());
        stats.put("groupCount", groupNodes.size());
        stats.put("linkCount", links.size());
        stats.put("totalLag", globalLag);

        result.put("topics", topicNodes);
        result.put("groups", groupNodes);
        result.put("links", links);
        result.put("stats", stats);
        return result;
    }

    /** Topic 概览视图：topics / stats。 */
    public Map<String, Object> toTopicsOverview(List<TopicInfo> topics, List<ConsumerGroupInfo> groups) {
        Map<String, Object> result = new HashMap<>();

        List<TopicOverviewNode> topicNodes = new ArrayList<>();
        Map<String, TopicOverviewNode> byName = new LinkedHashMap<>();
        try {
            if (topics != null) {
                for (TopicInfo t : topics) {
                    if (t == null) continue;
                    int partitionCount = TopicPartitionProjection.partitionCount(t.getPartitions());
                    int replicationFactor = TopicPartitionProjection.replicationFactor(t.getPartitions());
                    long totalMessages = TopicPartitionProjection.totalMessages(t.getPartitions());
                    List<Map<String, Object>> partitions = new ArrayList<>();
                    if (t.getPartitions() != null) {
                        for (TopicInfo.PartitionInfo p : t.getPartitions()) {
                            if (p == null) continue;
                            Map<String, Object> pm = new LinkedHashMap<>();
                            pm.put("partition", p.getPartition());
                            pm.put("leader", p.getLeader());
                            pm.put("replicas", p.getReplicas());
                            pm.put("isr", p.getIsr());
                            pm.put("earliestOffset", p.getEarliestOffset());
                            pm.put("latestOffset", p.getLatestOffset());
                            partitions.add(pm);
                        }
                    }
                    TopicOverviewNode node = new TopicOverviewNode(
                            t.getName(), t.isInternal(), partitionCount, replicationFactor,
                            totalMessages, partitions, new ArrayList<>());
                    topicNodes.add(node);
                    byName.put(node.name(), node);
                }
            }
        } catch (Exception e) {
            log.debug("Topic 概览构建 Topic 节点失败: {}", e.getMessage());
        }

        int groupCount = groups != null ? groups.size() : 0;
        int linkCount = 0;
        long globalLag = 0;
        for (GroupAggregate ga : aggregateByGroupAndTopic(groups)) {
            if (ga.topics.isEmpty()) continue;
            for (TopicAggregate ta : ga.topics) {
                TopicOverviewNode owner = byName.get(ta.topic);
                if (owner == null) continue;

                TopicLink link = toTopicLink(ga, ta);
                linkCount++;
                globalLag += link.lag();
                owner.consumers().add(new TopicConsumer(ga.groupId, ga.state, ga.memberCount, link));
            }
        }

        int subscribed = 0;
        List<Map<String, Object>> topicMaps = new ArrayList<>(topicNodes.size());
        for (TopicOverviewNode node : topicNodes) {
            if (node.subscribed()) subscribed++;
            topicMaps.add(node.toDetailMap());
        }
        Map<String, Object> stats = new LinkedHashMap<>();
        stats.put("topicCount", topicNodes.size());
        stats.put("subscribedCount", subscribed);
        stats.put("unsubscribedCount", topicNodes.size() - subscribed);
        stats.put("groupCount", groupCount);
        stats.put("linkCount", linkCount);
        stats.put("totalLag", globalLag);

        result.put("topics", topicMaps);
        result.put("stats", stats);
        return result;
    }
}
