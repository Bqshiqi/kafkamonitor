package cn.com.cintel.kafkamonitor.service.consumption;

import cn.com.cintel.kafkamonitor.dto.MessageInfo;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

import java.util.Date;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：真实 ConsumerRecord 的零 broker 字段映射（ADR 0070）。 */
class MessageProjectionTest {

    private static ConsumerRecord<String, String> record(String topic, int partition, long offset,
                                                          long timestamp, String key, String value,
                                                          Map<String, String> headers) {
        RecordHeaders recordHeaders = new RecordHeaders();
        headers.forEach((k, v) -> recordHeaders.add(k, v.getBytes()));
        return new ConsumerRecord<>(topic, partition, offset, timestamp, TimestampType.CREATE_TIME,
                key == null ? -1 : key.length(), value == null ? -1 : value.length(),
                key, value, recordHeaders, Optional.empty());
    }

    @Test
    void fromMapsAllFieldsAndHeaders() {
        long ts = 1766594400000L;
        ConsumerRecord<String, String> record = record("orders", 3, 42L, ts, "k-1", "v-1",
                Map.of("traceId", "t-1", "source", "unit"));

        MessageInfo info = MessageProjection.from(record);

        assertEquals("orders", info.getTopic());
        assertEquals(3, info.getPartition());
        assertEquals(42L, info.getOffset());
        assertEquals("k-1", info.getKey());
        assertEquals("v-1", info.getValue());
        assertEquals("t-1", info.getHeaders().get("traceId"));
        assertEquals("unit", info.getHeaders().get("source"));
        assertEquals(new Date(ts).toString(), info.getTimestamp());
        assertEquals("none", info.getCompressionType());
    }

    @Test
    void fromHandlesEmptyHeadersAndNullPayload() {
        ConsumerRecord<String, String> record = record("events", 0, 0L, 0L, null, null, Map.of());

        MessageInfo info = MessageProjection.from(record);

        assertEquals("events", info.getTopic());
        assertEquals(0, info.getPartition());
        assertEquals(0L, info.getOffset());
        assertNull(info.getKey());
        assertNull(info.getValue());
        assertTrue(info.getHeaders().isEmpty());
        assertEquals(new Date(0L).toString(), info.getTimestamp());
        assertEquals("none", info.getCompressionType());
    }
}
