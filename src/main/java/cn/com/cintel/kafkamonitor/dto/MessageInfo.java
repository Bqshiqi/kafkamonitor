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
public class MessageInfo {
    private String topic;
    private int partition;
    private long offset;
    private String key;
    private String value;
    private Map<String, String> headers;
    private String timestamp;
    private String compressionType; // gzip, lz4, snappy, zstd, none
    
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ProduceRequest {
        private String topic;
        private Integer partition;
        private String key;
        private String value;
        private Map<String, String> headers;
        private String compressionType; // gzip, lz4, snappy, zstd
    }
}
