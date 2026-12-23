package cn.com.cintel.kafkamonitor.service.connect;

import cn.com.cintel.kafkamonitor.dto.ConnectorPluginInfo;
import cn.com.cintel.kafkamonitor.dto.TaskInfo;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Kafka Connect 出站响应纯解码器：仅做 instanceof 保护与 null 安全字段提取，
 * 不依赖 Spring / HTTP / 数据库，可脱离真实 Connect 端点单测。
 */
public final class ConnectResponseDecoder {

    private ConnectResponseDecoder() {
    }

    /** connector 状态子文档的 typed 视图。 */
    public record ConnectorStatus(String state, String workerId, String trace) {
        public static final ConnectorStatus EMPTY = new ConnectorStatus(null, null, null);
    }

    /** 解码 status 响应中的 connector 子 Map；非 Map 或缺字段时返回空状态。 */
    public static ConnectorStatus decodeStatus(Object statusResp) {
        if (!(statusResp instanceof Map<?, ?> raw)) {
            return ConnectorStatus.EMPTY;
        }
        Object connector = raw.get("connector");
        if (!(connector instanceof Map<?, ?> connStatus)) {
            return ConnectorStatus.EMPTY;
        }
        return new ConnectorStatus(asString(connStatus.get("state")),
                asString(connStatus.get("worker_id")),
                asString(connStatus.get("trace")));
    }

    /** 解码 tasks 列表；逐元素 instanceof Map 保护，id 非 Number 时降级为 0。 */
    public static List<TaskInfo> decodeTasks(Object tasks) {
        if (!(tasks instanceof List<?> raw)) {
            return List.of();
        }
        List<TaskInfo> result = new ArrayList<>();
        for (Object element : raw) {
            if (!(element instanceof Map<?, ?> t)) {
                continue;
            }
            result.add(TaskInfo.builder()
                    .id(t.get("id") instanceof Number n ? n.intValue() : 0)
                    .state(asString(t.get("state")))
                    .workerId(asString(t.get("worker_id")))
                    .trace(asString(t.get("trace")))
                    .build());
        }
        return result;
    }

    /** 解码 connector-plugins 列表；逐元素 instanceof Map 保护，非 Map 元素跳过。 */
    public static List<ConnectorPluginInfo> decodePlugins(Object plugins) {
        if (!(plugins instanceof List<?> raw)) {
            return List.of();
        }
        List<ConnectorPluginInfo> result = new ArrayList<>();
        for (Object element : raw) {
            if (!(element instanceof Map<?, ?> m)) {
                continue;
            }
            result.add(ConnectorPluginInfo.builder()
                    .className(asString(m.get("class")))
                    .type(asString(m.get("type")))
                    .version(asString(m.get("version")))
                    .build());
        }
        return result;
    }

    /** 解码 config Map；跳过 null 值键以避免 "null" 串，非 Map 返回空 Map。 */
    public static Map<String, String> decodeConfig(Object config) {
        if (!(config instanceof Map<?, ?> raw)) {
            return Map.of();
        }
        Map<String, String> result = new LinkedHashMap<>();
        for (Map.Entry<?, ?> e : raw.entrySet()) {
            if (e.getKey() == null || e.getValue() == null) {
                continue;
            }
            result.put(String.valueOf(e.getKey()), asString(e.getValue()));
        }
        return result;
    }

    private static String asString(Object value) {
        return value != null ? String.valueOf(value) : null;
    }
}
