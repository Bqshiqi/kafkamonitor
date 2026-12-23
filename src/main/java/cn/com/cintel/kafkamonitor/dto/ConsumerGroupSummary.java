package cn.com.cintel.kafkamonitor.dto;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * 消费者组汇总口径（ADR 0038）：{@code totalLag} / {@code memberCount} / {@code topicCount}
 * 等 group 级投影的唯一定义。纯函数投影器，仅依赖 typed DTO 与 Java 标准库，
 * 无 Spring / Admin / DB / 时钟依赖。
 *
 * <p>{@code totalLag} 为该组所有非空 offsets 的 lag 之和；{@code topicCount} 为 offsets 中
 * 不同 topic 数（保留原口径，null topic 计为一个）；{@code memberCount} / {@code assignmentCount}
 * 在 members 为 null 时降级为 0。
 */
public record ConsumerGroupSummary(
        long totalLag,
        int memberCount,
        int topicCount,
        int partitionCount,
        long totalMessages,
        long totalCommitted,
        int assignmentCount) {

    public static ConsumerGroupSummary from(ConsumerGroupInfo group) {
        if (group == null) {
            return new ConsumerGroupSummary(0L, 0, 0, 0, 0L, 0L, 0);
        }
        long totalLag = 0L;
        long totalMessages = 0L;
        long totalCommitted = 0L;
        int partitionCount = 0;
        Set<String> topics = new LinkedHashSet<>();
        List<ConsumerGroupInfo.TopicOffsetInfo> offsets = group.getOffsets();
        if (offsets != null) {
            for (ConsumerGroupInfo.TopicOffsetInfo o : offsets) {
                if (o == null) continue;
                totalLag += o.getLag();
                totalMessages += o.getLogEndOffset();
                totalCommitted += o.getCurrentOffset();
                topics.add(o.getTopic());
                partitionCount++;
            }
        }
        List<ConsumerGroupInfo.MemberInfo> members = group.getMembers();
        int memberCount = members != null ? members.size() : 0;
        int assignmentCount = 0;
        if (members != null) {
            for (ConsumerGroupInfo.MemberInfo mi : members) {
                if (mi != null && mi.getAssignments() != null) {
                    assignmentCount += mi.getAssignments().size();
                }
            }
        }
        return new ConsumerGroupSummary(totalLag, memberCount, topics.size(), partitionCount,
                totalMessages, totalCommitted, assignmentCount);
    }
}
