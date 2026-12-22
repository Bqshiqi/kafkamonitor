package cn.com.cintel.kafkamonitor.service.connect;

import cn.com.cintel.kafkamonitor.dto.ConnectTestResult;
import cn.com.cintel.kafkamonitor.dto.ConnectorInfo;
import cn.com.cintel.kafkamonitor.entity.ConnectCluster;
import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import cn.com.cintel.kafkamonitor.service.ConnectClusterService;
import cn.com.cintel.kafkamonitor.service.KafkaClusterService;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

/**
 * DefaultConnectClient 单测：用 JDK 内置 HttpServer 作 mock HTTP 端点，不连真实 Kafka Connect/MySQL。
 */
class ConnectClientTest {

    private static final String CLUSTER = "kc";
    private static final String CONNECT = "conn";

    private HttpServer server;
    private ConnectClusterService connectClusterService;
    private KafkaClusterService kafkaClusterService;

    private volatile int responseStatus = 200;
    private volatile String responseBody = "{}";
    private final Map<String, String> pathBodies = new ConcurrentHashMap<>();
    private final List<String> seenPaths = new CopyOnWriteArrayList<>();

    @BeforeEach
    void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::handle);
        server.start();
        connectClusterService = mock(ConnectClusterService.class);
        kafkaClusterService = mock(KafkaClusterService.class);
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    private void handle(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        seenPaths.add(path);
        String body = pathBodies.getOrDefault(path, responseBody);
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(responseStatus, bytes.length == 0 ? -1 : bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            if (bytes.length > 0) {
                os.write(bytes);
            }
        }
    }

    private String baseUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    private DefaultConnectClient client() {
        return new DefaultConnectClient(connectClusterService, kafkaClusterService);
    }

    private void stubConnectClusterUrl(String url) {
        when(connectClusterService.getByClusterAndName(CLUSTER, CONNECT))
                .thenReturn(Optional.of(ConnectCluster.builder()
                        .clusterName(CLUSTER).connectName(CONNECT).connectUrl(url).build()));
    }

    private void stubKafkaClusterUrl(String url) {
        when(kafkaClusterService.getClusterByName(CONNECT))
                .thenReturn(Optional.of(KafkaCluster.builder()
                        .clusterName(CONNECT).connectUrl(url).build()));
    }

    @Test
    void testConnectionUsesConnectClusterUrlFirstAndNormalizesTrailingSlashes() {
        // connect_cluster 中的 URL 优先，且尾部多个斜杠被去掉
        stubConnectClusterUrl(baseUrl() + "///");
        stubKafkaClusterUrl("http://127.0.0.1:1"); // 若被误用会连接失败
        responseBody = "{\"version\":\"3.6.0\",\"commit\":\"abc123\",\"kafka_cluster_id\":\"kc-1\"}";

        ConnectTestResult r = client().testConnection(CLUSTER, CONNECT);

        assertTrue(r.isSuccess());
        assertEquals(baseUrl(), r.getUrl());
        assertEquals("3.6.0", r.getVersion());
        assertEquals("abc123", r.getCommit());
        assertEquals("kc-1", r.getKafkaClusterId());
        assertNull(r.getError());
        verify(kafkaClusterService, never()).getClusterByName(anyString());
        assertEquals(List.of("/"), seenPaths);
    }

    @Test
    void testConnectionFallsBackToKafkaClusterConnectUrl() {
        when(connectClusterService.getByClusterAndName(CLUSTER, CONNECT)).thenReturn(Optional.empty());
        stubKafkaClusterUrl(baseUrl() + "/");
        responseBody = "{\"version\":\"v\",\"commit\":\"c\",\"kafka_cluster_id\":\"id\"}";

        ConnectTestResult r = client().testConnection(CLUSTER, CONNECT);

        assertTrue(r.isSuccess());
        assertEquals(baseUrl(), r.getUrl());
        assertEquals("v", r.getVersion());
        // 原 testConnection 在 try 外与 buildClient 内各解析一次，保留双次查找行为
        verify(kafkaClusterService, atLeastOnce()).getClusterByName(CONNECT);
    }

    @Test
    void testConnectionThrowsWhenNeitherUrlExists() {
        when(connectClusterService.getByClusterAndName(CLUSTER, CONNECT)).thenReturn(Optional.empty());
        when(kafkaClusterService.getClusterByName(CONNECT)).thenReturn(Optional.empty());

        RuntimeException ex = assertThrows(RuntimeException.class,
                () -> client().testConnection(CLUSTER, CONNECT));

        assertTrue(ex.getMessage().contains("未找到 Connect 实例"));
        assertTrue(seenPaths.isEmpty());
    }

    @Test
    void testConnectionNon2xxDegradesToTypedFailure() {
        stubConnectClusterUrl(baseUrl());
        responseStatus = 500;
        responseBody = "{\"error\":\"boom\"}";

        ConnectTestResult r = client().testConnection(CLUSTER, CONNECT);

        assertFalse(r.isSuccess());
        assertEquals(baseUrl(), r.getUrl());
        assertNotNull(r.getError());
        assertNull(r.getVersion());
        assertNull(r.getCommit());
        assertNull(r.getKafkaClusterId());
    }

    @Test
    void testConnectionNetworkErrorDegradesToTypedFailure() {
        String url = baseUrl();
        stubConnectClusterUrl(url);
        server.stop(0); // 端口关闭，触发连接异常
        server = null;

        ConnectTestResult r = client().testConnection(CLUSTER, CONNECT);

        assertFalse(r.isSuccess());
        assertEquals(url, r.getUrl());
        assertNotNull(r.getError());
    }

    @Test
    void listConnectorNamesReadsConnectorsPath() {
        stubConnectClusterUrl(baseUrl());
        responseBody = "[\"a\",\"b\"]";

        assertEquals(List.of("a", "b"), client().listConnectorNames(CLUSTER, CONNECT));
        assertEquals(List.of("/connectors"), seenPaths);
    }

    @Test
    void getConnectorDetailMergesConfigAndStatusResponses() {
        stubConnectClusterUrl(baseUrl());
        pathBodies.put("/connectors/a", "{\"type\":\"sink\",\"config\":{\"connector.class\":\"X\"}}");
        pathBodies.put("/connectors/a/status", "{\"connector\":{\"state\":\"RUNNING\",\"worker_id\":\"w1\"},"
                + "\"tasks\":[{\"id\":0,\"state\":\"RUNNING\"}]}");

        ConnectorInfo info = client().getConnectorDetail(CLUSTER, CONNECT, "a");

        assertEquals("a", info.getName());
        assertEquals("sink", info.getType());
        assertEquals("RUNNING", info.getState());
        assertEquals("w1", info.getWorkerId());
        assertEquals(Map.of("connector.class", "X"), info.getConfig());
        assertEquals(1, info.getTasks().size());
        assertEquals(0, info.getTasks().get(0).getId());
        assertEquals(List.of("/connectors/a", "/connectors/a/status"), seenPaths);
    }
}
