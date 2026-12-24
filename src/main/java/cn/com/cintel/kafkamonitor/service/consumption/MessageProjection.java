package cn.com.cintel.kafkamonitor.service.consumption;

import cn.com.cintel.kafkamonitor.dto.MessageInfo;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;

import java.util.Date;
import java.util.HashMap;
import java.util.Map;

/** ConsumerRecord -> MessageInfo 纯投影（无 broker / Spring 依赖，ADR 0070）。 */
public final class MessageProjection {

    private MessageProjection() {
    }

    /** 逐字段映射真实 ConsumerRecord，保留标题、时间戳与 compressionType 语义。 */
    public static MessageInfo from(ConsumerRecord<String, String> record) {
        Map<String, String> headers = new HashMap<>();
        for (Header header : record.headers()) {
            headers.put(header.key(), new String(header.value()));
        }

        return MessageInfo.builder()
                .topic(record.topic())
                .partition(record.partition())
                .offset(record.offset())
                .key(record.key())
                .value(record.value())
                .headers(headers)
                .timestamp(new Date(record.timestamp()).toString())
                .compressionType("none") // Kafka自动处理压缩
                .build();
    }
}
