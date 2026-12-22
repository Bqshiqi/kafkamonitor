package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.dto.ConsumerGroupInfo;
import cn.com.cintel.kafkamonitor.dto.TopicInfo;
import cn.com.cintel.kafkamonitor.service.KafkaClusterManager;
import cn.com.cintel.kafkamonitor.service.admin.BatchPlanner;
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
            flat.add(BatchPlanner.projectConsumerGroup(g));
        }
        return buildResponse(clusterName, "consumer-groups", format, flat);
    }

    private ResponseEntity<byte[]> exportTopics(String clusterName, String format) {
        List<TopicInfo> topics = clusterManager.listTopics(clusterName, true);
        List<Map<String, Object>> flat = new ArrayList<>();
        for (TopicInfo t : topics) {
            flat.add(BatchPlanner.projectTopic(t));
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
                body = BatchPlanner.toCsv(data).getBytes(StandardCharsets.UTF_8);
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
}
