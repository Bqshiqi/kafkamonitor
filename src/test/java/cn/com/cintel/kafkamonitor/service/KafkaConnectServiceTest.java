package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.dto.ConnectTestResult;
import cn.com.cintel.kafkamonitor.dto.ConnectorInfo;
import cn.com.cintel.kafkamonitor.entity.ConnectCluster;
import cn.com.cintel.kafkamonitor.service.connect.ConnectClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class KafkaConnectServiceTest {

    private ConnectClient connectClient;
    private ConnectClusterService connectClusterService;
    private KafkaConnectService service;

    @BeforeEach
    void setUp() {
        connectClient = mock(ConnectClient.class);
        connectClusterService = mock(ConnectClusterService.class);
        service = new KafkaConnectService(connectClient, connectClusterService);
    }

    @Test
    void testConnectionReturnsTypedResult() {
        ConnectTestResult typed = ConnectTestResult.builder()
                .success(true).url("http://connect").version("v").build();
        when(connectClient.testConnection("c", "n")).thenReturn(typed);

        assertSame(typed, service.testConnection("c", "n"));
    }

    @Test
    void listConnectorsKeepsPerItemFallback() {
        when(connectClient.listConnectorNames("c", "n")).thenReturn(List.of("a", "b"));
        ConnectorInfo a = ConnectorInfo.builder().name("a").build();
        when(connectClient.getConnectorDetail("c", "n", "a")).thenReturn(a);
        when(connectClient.getConnectorDetail("c", "n", "b")).thenThrow(new RuntimeException("boom"));

        assertEquals(List.of(a), service.listConnectors("c", "n"));
    }

    @Test
    void connectorOperationsDelegateToPort() {
        Map<String, Object> config = Map.of("connector.class", "X");
        Map<String, Object> response = Map.of("name", "a");
        when(connectClient.createConnector("c", "n", config)).thenReturn(response);
        when(connectClient.updateConnectorConfig("c", "n", "a", config)).thenReturn(response);

        assertSame(response, service.createConnector("c", "n", config));
        assertSame(response, service.updateConnectorConfig("c", "n", "a", config));
        service.deleteConnector("c", "n", "a");
        service.pauseConnector("c", "n", "a");
        service.resumeConnector("c", "n", "a");
        service.restartConnector("c", "n", "a");
        service.restartTask("c", "n", "a", 2);
        assertTrue(service.listConnectorPlugins("c", "n").isEmpty());

        verify(connectClient).deleteConnector("c", "n", "a");
        verify(connectClient).pauseConnector("c", "n", "a");
        verify(connectClient).resumeConnector("c", "n", "a");
        verify(connectClient).restartConnector("c", "n", "a");
        verify(connectClient).restartTask("c", "n", "a", 2);
        verify(connectClient).listConnectorPlugins("c", "n");
    }

    @Test
    void instanceCrudRuntimeExceptionMapsToBadRequest() {
        when(connectClusterService.create(any())).thenThrow(new RuntimeException("dup"));
        when(connectClusterService.update(eq(7L), anyMap())).thenThrow(new RuntimeException("dup"));
        doThrow(new RuntimeException("dup")).when(connectClusterService).delete(7L);

        assertBadRequest(() -> service.createConnectCluster("c", ConnectCluster.builder().build()));
        assertBadRequest(() -> service.updateConnectCluster(7L, Map.of("connectName", "n")));
        assertBadRequest(() -> service.deleteConnectCluster(7L));
    }

    @Test
    void instanceCrudOtherExceptionMapsToInternalServerError() {
        // 自定义 Answer 可在未声明受检异常的方法上抛出 Exception，覆盖 catch(Exception) 分支
        doAnswer(inv -> {
            throw new Exception("db down");
        }).when(connectClusterService).create(any());
        doAnswer(inv -> {
            throw new Exception("db down");
        }).when(connectClusterService).update(eq(7L), anyMap());
        doAnswer(inv -> {
            throw new Exception("db down");
        }).when(connectClusterService).delete(7L);

        assertServerError(() -> service.createConnectCluster("c", ConnectCluster.builder().build()));
        assertServerError(() -> service.updateConnectCluster(7L, Map.of()));
        assertServerError(() -> service.deleteConnectCluster(7L));
    }

    @Test
    void createConnectClusterSetsClusterNameBeforeDelegating() {
        ConnectCluster connect = ConnectCluster.builder().connectName("n").build();
        when(connectClusterService.create(connect)).thenReturn(connect);

        ConnectCluster saved = service.createConnectCluster("c", connect);

        assertSame(connect, saved);
        assertEquals("c", connect.getClusterName());
    }

    private static void assertBadRequest(Runnable action) {
        ResponseStatusException ex = assertThrows(ResponseStatusException.class, action::run);
        assertEquals(400, ex.getStatusCode().value());
    }

    private static void assertServerError(Runnable action) {
        ResponseStatusException ex = assertThrows(ResponseStatusException.class, action::run);
        assertEquals(500, ex.getStatusCode().value());
    }
}
