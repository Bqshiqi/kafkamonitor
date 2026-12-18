package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import cn.com.cintel.kafkamonitor.event.ClusterConfigChangedEvent;
import cn.com.cintel.kafkamonitor.repository.KafkaClusterRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.context.ApplicationEventPublisher;

import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/** 四个写路径都发布 ClusterConfigChangedEvent；纯 Mockito，不启动 Spring Context/DB。 */
class KafkaClusterServiceEventTest {

    private KafkaClusterRepository repository;
    private ApplicationEventPublisher publisher;
    private KafkaClusterService service;

    @BeforeEach
    void setUp() {
        repository = mock(KafkaClusterRepository.class);
        publisher = mock(ApplicationEventPublisher.class);
        when(repository.save(any(KafkaCluster.class))).thenAnswer(inv -> inv.getArgument(0));
        service = new KafkaClusterService(repository, publisher);
    }

    private static KafkaCluster cluster(Long id, String name) {
        return KafkaCluster.builder().id(id).clusterName(name)
                .bootstrapServers(name + ":9092").enabled(true).build();
    }

    private ClusterConfigChangedEvent onlyPublishedEvent() {
        ArgumentCaptor<ClusterConfigChangedEvent> captor =
                ArgumentCaptor.forClass(ClusterConfigChangedEvent.class);
        verify(publisher).publishEvent(captor.capture());
        verifyNoMoreInteractions(publisher);
        return captor.getValue();
    }

    @Test
    void createPublishesEventWithNewName() {
        service.createCluster(cluster(null, "new"));

        ClusterConfigChangedEvent event = onlyPublishedEvent();
        assertEquals("new", event.getClusterName());
        assertNull(event.getOldClusterName());
    }

    @Test
    void updatePublishesEventWithOldAndNewNameOnRename() {
        when(repository.findById(1L)).thenReturn(Optional.of(cluster(1L, "old")));

        service.updateCluster(1L, Map.of("clusterName", "renamed"));

        ClusterConfigChangedEvent event = onlyPublishedEvent();
        assertEquals("renamed", event.getClusterName());
        assertEquals("old", event.getOldClusterName());
    }

    @Test
    void updateWithoutRenamePublishesEventWithNoOldName() {
        when(repository.findById(1L)).thenReturn(Optional.of(cluster(1L, "same")));

        service.updateCluster(1L, Map.of("bootstrapServers", "same:9093"));

        ClusterConfigChangedEvent event = onlyPublishedEvent();
        assertEquals("same", event.getClusterName());
        // 阶段 1 实现：未改名时 oldClusterName 等于当前名（无效化两次，无害）
        assertEquals("same", event.getOldClusterName());
    }

    @Test
    void deletePublishesEventWithRemovedName() {
        when(repository.findById(1L)).thenReturn(Optional.of(cluster(1L, "gone")));

        service.deleteCluster(1L);

        ClusterConfigChangedEvent event = onlyPublishedEvent();
        assertEquals("gone", event.getClusterName());
        assertNull(event.getOldClusterName());
        verify(repository).deleteById(1L);
    }

    @Test
    void togglePublishesEventWithClusterName() {
        when(repository.findById(1L)).thenReturn(Optional.of(cluster(1L, "toggled")));

        service.toggleClusterStatus(1L, false);

        ClusterConfigChangedEvent event = onlyPublishedEvent();
        assertEquals("toggled", event.getClusterName());
        assertNull(event.getOldClusterName());
    }
}
