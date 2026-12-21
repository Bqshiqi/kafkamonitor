package cn.com.cintel.kafkamonitor.metrics;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class MetricsCatalogTest {

    @Test
    void buildsDimensionKeys() {
        assertEquals("cluster", MetricsCatalog.clusterKey());
        assertEquals("topic-orders", MetricsCatalog.topicKey("orders"));
        assertEquals("group-app-1", MetricsCatalog.groupKey("app-1"));
        assertEquals("broker-7", MetricsCatalog.brokerKey(7));
    }

    @Test
    void stripsTopicPrefixOnlyWhenPresent() {
        assertEquals("orders", MetricsCatalog.topicNameFromKey("topic-orders"));
        assertEquals("group-app", MetricsCatalog.topicNameFromKey("group-app"));
        assertNull(MetricsCatalog.topicNameFromKey(null));
    }

    /**
     * 读写一致性：Catalog 中每个 metricType 常量都必须在 writer 中以常量形式被引用，
     * 且 writer 中不得残留该类型的裸字符串字面量。
     */
    @Test
    void everyCatalogMetricTypeIsWrittenViaConstant() throws Exception {
        Path writer = Path.of("src/main/java/cn/com/cintel/kafkamonitor/service/MetricsCollectorService.java");
        String source = Files.readString(writer, StandardCharsets.UTF_8);

        Set<String> keyConstants = Set.of("CLUSTER_KEY", "TOPIC_PREFIX", "GROUP_PREFIX", "BROKER_PREFIX");
        List<String> checked = new ArrayList<>();
        for (Field f : MetricsCatalog.class.getDeclaredFields()) {
            if (!Modifier.isStatic(f.getModifiers()) || !Modifier.isFinal(f.getModifiers())
                    || f.getType() != String.class || keyConstants.contains(f.getName())) {
                continue;
            }
            String value = (String) f.get(null);
            checked.add(f.getName());
            assertTrue(source.contains(f.getName()),
                    "writer 未引用 Catalog 常量 " + f.getName());
            assertFalse(source.contains("\"" + value + "\""),
                    "writer 仍残留裸字符串指标类型 \"" + value + "\"");
        }
        assertEquals(25, checked.size(), "Catalog 中 metricType 常量数量意外变化");
    }
}
