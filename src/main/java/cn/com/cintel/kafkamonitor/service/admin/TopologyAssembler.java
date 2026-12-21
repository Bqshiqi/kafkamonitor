package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.dto.ConsumerGroupInfo;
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
 * 两个视图共享一份 byTopic 聚合，但各自保留原有降级语义与 totalLag 口径
 * （拓扑按 group 的 groupLag 累加，概览按 link 的 tLag 累加）。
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
                GroupAggregate ga = new GroupAggregate();
                ga.groupId = g.getGroupId();
                ga.state = g.getState();
                ga.protocol = g.getProtocol();
                ga.memberCount = g.getMembers() != null ? g.getMembers().size() : 0;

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
                    long totalOffset = 0;
                    int partitionCount = 0;
                    if (t.getPartitions() != null) {
                        partitionCount = t.getPartitions().size();
                        for (TopicInfo.PartitionInfo p : t.getPartitions()) {
                            if (p != null) totalOffset += p.getLatestOffset();
                        }
                    }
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
            long groupTotal = 0, groupCommitted = 0, groupLag = 0;
            int groupPartitions = 0;
            List<Map<String, Object>> topicDetails = new ArrayList<>();
            for (TopicAggregate ta : ga.topics) {
                groupTotal += ta.totalOffset;
                groupCommitted += ta.committedOffset;
                groupLag += ta.lag;
                groupPartitions += ta.partitionCount;

                Map<String, Object> td = new LinkedHashMap<>();
                td.put("topic", ta.topic);
                td.put("partitions", ta.partitions);
                td.put("partitionCount", ta.partitionCount);
                td.put("totalOffset", ta.totalOffset);
                td.put("committedOffset", ta.committedOffset);
                td.put("lag", ta.lag);
                topicDetails.add(td);

                Map<String, Object> link = new LinkedHashMap<>();
                link.put("topic", ta.topic);
                link.put("group", ga.groupId);
                link.put("partitions", ta.partitions);
                link.put("partitionCount", ta.partitionCount);
                link.put("totalOffset", ta.totalOffset);
                link.put("committedOffset", ta.committedOffset);
                link.put("lag", ta.lag);
                links.add(link);
            }

            Map<String, Object> gn = new LinkedHashMap<>();
            gn.put("groupId", ga.groupId);
            gn.put("state", ga.state);
            gn.put("protocol", ga.protocol);
            gn.put("memberCount", ga.memberCount);
            gn.put("topicCount", topicDetails.size());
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

        List<Map<String, Object>> topicNodes = new ArrayList<>();
        Map<String, Map<String, Object>> byName = new LinkedHashMap<>();
        try {
            if (topics != null) {
                for (TopicInfo t : topics) {
                    if (t == null) continue;
                    int partitionCount = t.getPartitions() != null ? t.getPartitions().size() : 0;
                    int replicationFactor = (t.getPartitions() != null && !t.getPartitions().isEmpty()
                            && t.getPartitions().get(0) != null && t.getPartitions().get(0).getReplicas() != null)
                            ? t.getPartitions().get(0).getReplicas().size() : 0;
                    long totalMessages = 0;
                    List<Map<String, Object>> partitions = new ArrayList<>();
                    if (t.getPartitions() != null) {
                        for (TopicInfo.PartitionInfo p : t.getPartitions()) {
                            if (p == null) continue;
                            totalMessages += p.getLatestOffset();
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
                    Map<String, Object> tm = new LinkedHashMap<>();
                    tm.put("name", t.getName());
                    tm.put("internal", t.isInternal());
                    tm.put("partitionCount", partitionCount);
                    tm.put("replicationFactor", replicationFactor);
                    tm.put("totalMessages", totalMessages);
                    tm.put("partitions", partitions);
                    tm.put("consumerGroupCount", 0);
                    tm.put("totalLag", 0L);
                    tm.put("consumers", new ArrayList<Map<String, Object>>());
                    topicNodes.add(tm);
                    byName.put(t.getName(), tm);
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
                Map<String, Object> owner = byName.get(ta.topic);
                if (owner == null) continue;

                linkCount++;
                globalLag += ta.lag;

                @SuppressWarnings("unchecked")
                List<Map<String, Object>> consumers = (List<Map<String, Object>>) owner.get("consumers");
                Map<String, Object> c = new LinkedHashMap<>();
                c.put("groupId", ga.groupId);
                c.put("state", ga.state);
                c.put("memberCount", ga.memberCount);
                c.put("partitionCount", ta.partitionCount);
                c.put("partitions", ta.partitions);
                c.put("totalOffset", ta.totalOffset);
                c.put("committedOffset", ta.committedOffset);
                c.put("lag", ta.lag);
                consumers.add(c);

                owner.put("consumerGroupCount", consumers.size());
                owner.put("totalLag", ((Number) owner.get("totalLag")).longValue() + ta.lag);
            }
        }

        int subscribed = 0;
        for (Map<String, Object> t : topicNodes) {
            if (((Number) t.get("consumerGroupCount")).intValue() > 0) subscribed++;
        }
        Map<String, Object> stats = new LinkedHashMap<>();
        stats.put("topicCount", topicNodes.size());
        stats.put("subscribedCount", subscribed);
        stats.put("unsubscribedCount", topicNodes.size() - subscribed);
        stats.put("groupCount", groupCount);
        stats.put("linkCount", linkCount);
        stats.put("totalLag", globalLag);

        result.put("topics", topicNodes);
        result.put("stats", stats);
        return result;
    }
}
