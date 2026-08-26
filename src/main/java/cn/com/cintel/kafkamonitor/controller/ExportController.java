package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.dto.ConsumerGroupInfo;
import cn.com.cintel.kafkamonitor.dto.TopicInfo;
import cn.com.cintel.kafkamonitor.service.KafkaClusterManager;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

/**
 * 数据导出接口：消费者组列表、Topic 列表、消息内容 导出为 CSV / JSON
 */
@RestController
@RequestMapping("/api/kafka/{clusterName}")
public class ExportController {

    private final KafkaClusterManager clusterManager;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public ExportController(KafkaClusterManager clusterManager) {
        this.clusterManager = clusterManager;
    }

    @GetMapping("/export")
    public ResponseEntity<byte[]> export(
            @PathVariable String clusterName,
            @RequestParam String type,          // consumer-groups | topics | messages
            @RequestParam(defaultValue = "csv") String format, // csv | json
            @RequestParam(required = false) String topic,      // 仅 messages 使用
            @RequestParam(defaultValue = "100") int maxMessages) {

        switch (type) {
            case "consumer-groups":
                return exportConsumerGroups(clusterName, format);
            case "topics":
                return exportTopics(clusterName, format);
            case "messages":
                return exportMessages(clusterName, topic, maxMessages, format);
            default:
                return ResponseEntity.badRequest()
                        .body(("不支持的导出类型: " + type).getBytes(StandardCharsets.UTF_8));
        }
    }

    private ResponseEntity<byte[]> exportConsumerGroups(String clusterName, String format) {
        List<ConsumerGroupInfo> groups = null;
        try {
            groups = clusterManager.listConsumerGroups(clusterName);
        } catch (ExecutionException e) {
            throw new RuntimeException(e);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        List<Map<String, Object>> flat = new ArrayList<>();
        for (ConsumerGroupInfo g : groups) {
            long totalLag = 0, totalMessages = 0, totalCommitted = 0;
            int partitions = 0;
            for (ConsumerGroupInfo.TopicOffsetInfo o : g.getOffsets()) {
                totalLag += o.getLag();
                totalMessages += o.getLogEndOffset();
                totalCommitted += o.getCurrentOffset();
                partitions += 1;
            }
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("groupId", g.getGroupId());
            row.put("state", g.getState());
            row.put("protocol", g.getProtocol());
            row.put("groupType", g.getGroupType());
            row.put("memberCount", g.getMembers() != null ? g.getMembers().size() : 0);
            row.put("topicCount", g.getOffsets().stream()
                    .map(ConsumerGroupInfo.TopicOffsetInfo::getTopic).distinct().count());
            row.put("partitionCount", partitions);
            row.put("totalLag", totalLag);
            row.put("totalMessages", totalMessages);
            row.put("totalCommitted", totalCommitted);
            flat.add(row);
        }
        return buildResponse(clusterName, "consumer-groups", format, flat);
    }

    private ResponseEntity<byte[]> exportTopics(String clusterName, String format) {
        List<TopicInfo> topics = clusterManager.listTopics(clusterName, true);
        List<Map<String, Object>> flat = new ArrayList<>();
        for (TopicInfo t : topics) {
            List<TopicInfo.PartitionInfo> partitions = t.getPartitions() != null ? t.getPartitions() : new ArrayList<>();
            int partitionCount = partitions.size();
            long totalSize = 0, totalMsg = 0;
            for (TopicInfo.PartitionInfo p : partitions) {
                totalSize += p.getSize();
                totalMsg += (p.getLatestOffset() - p.getEarliestOffset());
            }
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("name", t.getName());
            row.put("internal", t.isInternal());
            row.put("partitionCount", partitionCount);
            row.put("totalSize", totalSize);
            row.put("totalMessages", totalMsg);
            flat.add(row);
        }
        return buildResponse(clusterName, "topics", format, flat);
    }

    private ResponseEntity<byte[]> exportMessages(String clusterName, String topic,
                                                  int maxMessages, String format) {
        if (topic == null || topic.isEmpty()) {
            return ResponseEntity.badRequest()
                    .body("导出消息需要指定 topic 参数".getBytes(StandardCharsets.UTF_8));
        }
        List<Map<String, Object>> messages = clusterManager.exportMessages(clusterName, topic, maxMessages);
        return buildResponse(clusterName, "messages-" + topic, format, messages);
    }

    private ResponseEntity<byte[]> buildResponse(String clusterName, String name,
                                                 String format, List<Map<String, Object>> data) {
        try {
            byte[] body;
            String filename;
            if ("json".equalsIgnoreCase(format)) {
                body = objectMapper.writerWithDefaultPrettyPrinter()
                        .writeValueAsBytes(data);
                filename = String.format("%s_%s_%s.json",
                        name, clusterName,
                        LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMddHHmmss")));
            } else {
                body = toCsv(data).getBytes(StandardCharsets.UTF_8);
                filename = String.format("%s_%s_%s.csv",
                        name, clusterName,
                        LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMddHHmmss")));
            }
            HttpHeaders headers = new HttpHeaders();
            headers.setContentType(MediaType.parseMediaType("text/csv;charset=UTF-8"));
            if ("json".equalsIgnoreCase(format)) {
                headers.setContentType(MediaType.APPLICATION_JSON);
            }
            headers.setContentDispositionFormData("attachment", filename);
            return new ResponseEntity<>(body, headers, HttpStatus.OK);
        } catch (Exception e) {
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(("导出失败: " + e.getMessage()).getBytes(StandardCharsets.UTF_8));
        }
    }

    private String toCsv(List<Map<String, Object>> data) {
        if (data.isEmpty()) {
            return "无数据\r\n";
        }
        StringBuilder sb = new StringBuilder();
        List<String> headers = new ArrayList<>(data.get(0).keySet());
        sb.append(String.join(",", headers)).append("\r\n");
        for (Map<String, Object> row : data) {
            List<String> cells = new ArrayList<>();
            for (String h : headers) {
                Object v = row.get(h);
                cells.add(escapeCsv(v == null ? "" : v.toString()));
            }
            sb.append(String.join(",", cells)).append("\r\n");
        }
        return sb.toString();
    }

    private String escapeCsv(String value) {
        if (value.contains(",") || value.contains("\"") || value.contains("\r") || value.contains("\n")) {
            return "\"" + value.replace("\"", "\"\"") + "\"";
        }
        return value;
    }
}
