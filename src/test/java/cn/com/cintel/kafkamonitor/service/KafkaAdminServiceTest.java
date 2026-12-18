package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.config.ClusterConnectionConfig;
import cn.com.cintel.kafkamonitor.event.ClusterConfigChangedEvent;
import org.apache.kafka.clients.admin.Admin;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.context.event.EventListener;

import java.lang.reflect.Method;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

class KafkaAdminServiceTest {

    private ClusterConnectionConfig connectionConfig;
    private Function<Properties, Admin> factory;
    private KafkaAdminService service;

    @BeforeEach
    void setUp() {
        connectionConfig = mock(ClusterConnectionConfig.class);
        when(connectionConfig.adminProperties(anyString())).thenReturn(new Properties());
        factory = props -> mock(Admin.class);
        service = new KafkaAdminService(connectionConfig) {
            @Override
            protected Admin createAdmin(Properties props) {
                return factory.apply(props);
            }
        };
    }

    @Test
    void cachesAdminPerCluster() {
        Admin first = mock(Admin.class);
        factory = props -> first;

        assertSame(first, service.getAdminClient("c1"));
        assertSame(first, service.getAdminClient("c1"));
        verify(connectionConfig, times(1)).adminProperties("c1");
    }

    @Test
    void clusterEventInvalidatesCacheAndClosesOldAdmin() throws Exception {
        Admin first = mock(Admin.class);
        Admin second = mock(Admin.class);
        AtomicInteger index = new AtomicInteger();
        factory = props -> index.getAndIncrement() == 0 ? first : second;

        assertSame(first, service.getAdminClient("c"));
        Method listener = KafkaAdminService.class.getMethod(
                "onClusterConfigChanged", ClusterConfigChangedEvent.class);
        assertTrue(listener.isAnnotationPresent(EventListener.class));

        service.onClusterConfigChanged(new ClusterConfigChangedEvent("c"));

        verify(first).close();
        assertSame(second, service.getAdminClient("c"));
    }

    @Test
    void renameEventInvalidatesBothOldAndNewNames() {
        Admin oldAdmin = mock(Admin.class);
        Admin newAdmin = mock(Admin.class);
        Admin recreatedOld = mock(Admin.class);
        Admin recreatedNew = mock(Admin.class);
        AtomicInteger index = new AtomicInteger();
        List<Admin> sequence = List.of(oldAdmin, newAdmin, recreatedOld, recreatedNew);
        factory = props -> sequence.get(index.getAndIncrement());

        assertSame(oldAdmin, service.getAdminClient("old"));
        assertSame(newAdmin, service.getAdminClient("new"));

        service.onClusterConfigChanged(new ClusterConfigChangedEvent("new", "old"));

        verify(oldAdmin).close();
        verify(newAdmin).close();
        assertSame(recreatedOld, service.getAdminClient("old"));
        assertSame(recreatedNew, service.getAdminClient("new"));
    }
}
