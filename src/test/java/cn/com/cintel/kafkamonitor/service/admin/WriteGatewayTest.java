package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.service.KafkaAdminService;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.AlterConfigsResult;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DeleteTopicsResult;
import org.apache.kafka.clients.admin.ElectLeadersResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.ElectionType;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class WriteGatewayTest {

    private static final String CLUSTER = "c";

    private KafkaAdminService adminService;
    private Admin admin;
    private WriteGateway gateway;

    @BeforeEach
    void setUp() {
        adminService = mock(KafkaAdminService.class);
        admin = mock(Admin.class);
        when(adminService.getAdminClient(CLUSTER)).thenReturn(admin);
        gateway = new DefaultWriteGateway(adminService);
    }

    @Test
    @SuppressWarnings("unchecked")
    void createTopicsForwardsNewTopicsAndWaits() throws Exception {
        CreateTopicsResult result = mock(CreateTopicsResult.class);
        KafkaFuture<Void> future = mock(KafkaFuture.class);
        when(result.all()).thenReturn(future);
        when(admin.createTopics(anyCollection())).thenReturn(result);

        NewTopic topic = new NewTopic("t", 3, (short) 2).configs(Map.of("cleanup.policy", "compact"));
        gateway.createTopics(CLUSTER, List.of(topic));

        ArgumentCaptor<Collection<NewTopic>> captor = ArgumentCaptor.forClass(Collection.class);
        verify(admin).createTopics(captor.capture());
        NewTopic passed = captor.getValue().iterator().next();
        assertEquals("t", passed.name());
        assertEquals(3, passed.numPartitions());
        assertEquals((short) 2, passed.replicationFactor());
        assertEquals(Map.of("cleanup.policy", "compact"), passed.configs());
        verify(future).get();
    }

    @Test
    @SuppressWarnings("unchecked")
    void createTopicsPropagatesExecutionException() throws Exception {
        CreateTopicsResult result = mock(CreateTopicsResult.class);
        KafkaFuture<Void> future = mock(KafkaFuture.class);
        when(result.all()).thenReturn(future);
        when(admin.createTopics(anyCollection())).thenReturn(result);
        ExecutionException boom = new ExecutionException(new RuntimeException("boom"));
        when(future.get()).thenThrow(boom);

        ExecutionException thrown = assertThrows(ExecutionException.class,
                () -> gateway.createTopics(CLUSTER, List.of(new NewTopic("t", 1, (short) 1))));
        assertSame(boom, thrown);
    }

    @Test
    @SuppressWarnings("unchecked")
    void deleteTopicsForwardsNamesAndWaits() throws Exception {
        DeleteTopicsResult result = mock(DeleteTopicsResult.class);
        KafkaFuture<Void> future = mock(KafkaFuture.class);
        when(result.all()).thenReturn(future);
        when(admin.deleteTopics(anyCollection())).thenReturn(result);

        gateway.deleteTopics(CLUSTER, List.of("a", "b"));

        verify(admin).deleteTopics(List.of("a", "b"));
        verify(future).get();
    }

    @Test
    @SuppressWarnings("unchecked")
    void incrementalAlterConfigsForwardsConfigsAndWaits() throws Exception {
        AlterConfigsResult result = mock(AlterConfigsResult.class);
        KafkaFuture<Void> future = mock(KafkaFuture.class);
        when(result.all()).thenReturn(future);
        when(admin.incrementalAlterConfigs(anyMap())).thenReturn(result);

        ConfigResource resource = new ConfigResource(ConfigResource.Type.BROKER, "1");
        List<AlterConfigOp> ops = List.of(new AlterConfigOp(new ConfigEntry("k", "v"), AlterConfigOp.OpType.SET));
        gateway.incrementalAlterConfigs(CLUSTER, Map.of(resource, ops));

        verify(admin).incrementalAlterConfigs(Map.of(resource, ops));
        verify(future).get();
    }

    @Test
    @SuppressWarnings("unchecked")
    void incrementalAlterConfigsWithTimeoutUsesTimedGet() throws Exception {
        AlterConfigsResult result = mock(AlterConfigsResult.class);
        KafkaFuture<Void> future = mock(KafkaFuture.class);
        when(result.all()).thenReturn(future);
        when(admin.incrementalAlterConfigs(anyMap())).thenReturn(result);

        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "t");
        gateway.incrementalAlterConfigs(CLUSTER, Map.of(resource, List.of()), 15, TimeUnit.SECONDS);

        verify(future).get(15L, TimeUnit.SECONDS);
        verify(future, never()).get();
    }

    @Test
    @SuppressWarnings("unchecked")
    void electLeadersForwardsTypeAndPartitionsAndWaits() throws Exception {
        ElectLeadersResult result = mock(ElectLeadersResult.class);
        KafkaFuture<Void> future = mock(KafkaFuture.class);
        when(result.all()).thenReturn(future);
        when(admin.electLeaders(any(ElectionType.class), anySet())).thenReturn(result);

        Set<TopicPartition> partitions = Set.of(new TopicPartition("t", 0));
        gateway.electLeaders(CLUSTER, ElectionType.UNCLEAN, partitions);

        verify(admin).electLeaders(ElectionType.UNCLEAN, partitions);
        verify(future).get();
    }
}
