package cn.com.cintel.kafkamonitor.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;
import java.util.Map;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ConsumerGroupInfo {
    private String groupId;
    private String state; // Empty, PreparingRebalance, CompletingRebalance, Stable, Dead
    private String protocol;
    private String groupType; // CLASSIC, CONSUMER (Kafka 3.9+)
    /** 组成员数（列表接口一次批量查询填充，避免前端逐组请求详情） */
    private Integer memberCount;
    private List<MemberInfo> members;
    private List<TopicOffsetInfo> offsets;
    
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class MemberInfo {
        private String memberId;
        private String clientId;
        private String host;
        private List<String> assignments;
    }
    
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class TopicOffsetInfo {
        private String topic;
        private int partition;
        private long currentOffset;
        private long logEndOffset;
        private long lag; // 积压量
    }
}
