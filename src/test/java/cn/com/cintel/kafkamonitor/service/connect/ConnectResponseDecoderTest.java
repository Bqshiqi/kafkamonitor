package cn.com.cintel.kafkamonitor.service.connect;

import cn.com.cintel.kafkamonitor.dto.ConnectorPluginInfo;
import cn.com.cintel.kafkamonitor.dto.TaskInfo;
import cn.com.cintel.kafkamonitor.service.connect.ConnectResponseDecoder.ConnectorStatus;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** ConnectResponseDecoder 纯单测：只验证 instanceof 保护、null 安全与降级语义，零 HTTP/DB。 */
class ConnectResponseDecoderTest {

    @Test
    void decodeStatusReadsConnectorSubMap() {
        ConnectorStatus status = ConnectResponseDecoder.decodeStatus(Map.of(
                "connector", Map.of("state", "RUNNING", "worker_id", "w1", "trace", "t1")));

        assertEquals("RUNNING", status.state());
        assertEquals("w1", status.workerId());
        assertEquals("t1", status.trace());
    }

    @Test
    void decodeStatusDegradesWhenConnectorNotMapOrMissing() {
        assertEquals(ConnectorStatus.EMPTY, ConnectResponseDecoder.decodeStatus(Map.of("connector", "bad")));
        assertEquals(ConnectorStatus.EMPTY, ConnectResponseDecoder.decodeStatus(Map.of()));
        assertEquals(ConnectorStatus.EMPTY, ConnectResponseDecoder.decodeStatus(null));
        assertEquals(ConnectorStatus.EMPTY, ConnectResponseDecoder.decodeStatus("not-a-map"));

        Map<String, Object> nullSub = new HashMap<>();
        nullSub.put("state", null);
        nullSub.put("worker_id", null);
        nullSub.put("trace", null);
        ConnectorStatus nullFields = ConnectResponseDecoder.decodeStatus(Map.of("connector", nullSub));
        assertNull(nullFields.state());
        assertNull(nullFields.workerId());
        assertNull(nullFields.trace());
    }

    @Test
    void decodeTasksReadsTypedListAndSkipsBadElements() {
        Map<String, Object> nullFields = new HashMap<>();
        nullFields.put("id", "3");
        nullFields.put("state", null);
        nullFields.put("worker_id", null);
        nullFields.put("trace", null);
        List<TaskInfo> tasks = ConnectResponseDecoder.decodeTasks(Arrays.asList(
                Map.of("id", 2, "state", "FAILED", "worker_id", "w2", "trace", "err"),
                "not-a-map",
                nullFields));

        assertEquals(2, tasks.size());
        assertEquals(2, tasks.get(0).getId());
        assertEquals("FAILED", tasks.get(0).getState());
        assertEquals("w2", tasks.get(0).getWorkerId());
        assertEquals("err", tasks.get(0).getTrace());
        assertEquals(0, tasks.get(1).getId()); // id 非 Number → 0
        assertNull(tasks.get(1).getState());
        assertNull(tasks.get(1).getWorkerId());
        assertNull(tasks.get(1).getTrace());
    }

    @Test
    void decodeTasksHandlesEmptyAndNull() {
        assertEquals(List.of(), ConnectResponseDecoder.decodeTasks(List.of()));
        assertEquals(List.of(), ConnectResponseDecoder.decodeTasks(null));
        assertEquals(List.of(), ConnectResponseDecoder.decodeTasks("not-a-list"));
        assertEquals(0, ConnectResponseDecoder.decodeTasks(List.of(new HashMap<>())).get(0).getId());
    }

    @Test
    void decodePluginsSkipsNonMapAndNullFields() {
        Map<String, Object> nullFields = new HashMap<>();
        nullFields.put("class", null);
        nullFields.put("type", "source");
        nullFields.put("version", null);
        List<ConnectorPluginInfo> plugins = ConnectResponseDecoder.decodePlugins(Arrays.asList(
                Map.of("class", "com.example.Sink", "type", "sink", "version", "1.0"),
                null,
                nullFields));

        assertEquals(2, plugins.size());
        assertEquals("com.example.Sink", plugins.get(0).getClassName());
        assertEquals("sink", plugins.get(0).getType());
        assertEquals("1.0", plugins.get(0).getVersion());
        assertNull(plugins.get(1).getClassName());
        assertEquals("source", plugins.get(1).getType());
        assertNull(plugins.get(1).getVersion());
        assertEquals(List.of(), ConnectResponseDecoder.decodePlugins(List.of()));
        assertEquals(List.of(), ConnectResponseDecoder.decodePlugins(null));
        assertEquals(List.of(), ConnectResponseDecoder.decodePlugins("not-a-list"));
    }

    @Test
    void decodeConfigSkipsNullValuesAndGuardsNonMap() {
        Map<String, Object> raw = new LinkedHashMap<>();
        raw.put("connector.class", "com.example.Sink");
        raw.put("tasks.max", 3);
        raw.put("nullable.key", null);
        raw.put("empty.key", "");

        Map<String, String> config = ConnectResponseDecoder.decodeConfig(raw);

        assertEquals(Map.of("connector.class", "com.example.Sink", "tasks.max", "3", "empty.key", ""), config);
        assertFalse(config.containsValue("null"));
        assertFalse(config.containsKey("nullable.key"));
        assertEquals(Map.of(), ConnectResponseDecoder.decodeConfig("not-a-map"));
        assertEquals(Map.of(), ConnectResponseDecoder.decodeConfig(null));
    }
}
