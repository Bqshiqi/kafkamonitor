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
public class TopicInfo {
    private String name;
    private boolean internal;
    private List<PartitionInfo> partitions;
    private Map<String, String> configs;
    
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class PartitionInfo {
        private int partition;
        private int leader;
        private List<Integer> replicas;
        private List<Integer> isr; // In-Sync Replicas
        private long size;
        private long earliestOffset;
        private long latestOffset;
    }
}
