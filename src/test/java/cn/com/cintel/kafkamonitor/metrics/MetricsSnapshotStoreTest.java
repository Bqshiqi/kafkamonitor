package cn.com.cintel.kafkamonitor.metrics;

import cn.com.cintel.kafkamonitor.entity.MetricsSnapshot;
import cn.com.cintel.kafkamonitor.repository.MetricsSnapshotRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class MetricsSnapshotStoreTest {

    private MetricsSnapshotRepository repository;
    private MetricsSnapshotStore store;
    private LocalDateTime from;
    private LocalDateTime to;

    @BeforeEach
    void setUp() {
        repository = mock(MetricsSnapshotRepository.class);
        store = new MetricsSnapshotStore(repository);
        to = LocalDateTime.of(2026, 12, 21, 12, 0);
        from = to.minusHours(1);
    }

    private static MetricsSnapshot snap(double value) {
        return MetricsSnapshot.builder().metricValue(value).build();
    }

    @Test
    void latestLongReturnsValueOrZero() {
        when(repository.findFirstByClusterNameAndMetricTypeAndMetricKeyOrderByRecordedAtDesc(
                "c", "t", "cluster")).thenReturn(snap(42.9));

        assertEquals(42L, store.latestLong("c", "t", "cluster"));
        assertEquals(0L, store.latestLong("c", "t", "missing"));
    }

    @Test
    void latestDoubleAndIntHandleNull() {
        when(repository.findFirstByClusterNameAndMetricTypeAndMetricKeyOrderByRecordedAtDesc(
                "c", "d", "cluster")).thenReturn(snap(3.75));

        assertEquals(3.75, store.latestDouble("c", "d", "cluster"));
        assertEquals(0.0, store.latestDouble("c", "d", "missing"));
        assertEquals(0, store.latestInt("c", "d", "missing"));
    }

    @Test
    void latestDoesNotCache() {
        when(repository.findFirstByClusterNameAndMetricTypeAndMetricKeyOrderByRecordedAtDesc(
                "c", "t", "cluster")).thenReturn(snap(1.0));

        store.latestDouble("c", "t", "cluster");
        store.latestDouble("c", "t", "cluster");

        verify(repository, times(2))
                .findFirstByClusterNameAndMetricTypeAndMetricKeyOrderByRecordedAtDesc("c", "t", "cluster");
    }

    @Test
    void rangeUsesKeyFilterWhenKeyProvided() {
        List<MetricsSnapshot> rows = List.of(snap(1.0), snap(2.0));
        when(repository.findByClusterNameAndMetricTypeAndMetricKeyAndRecordedAtBetweenOrderByRecordedAtAsc(
                "c", "t", "topic-x", from, to)).thenReturn(rows);

        assertEquals(rows, store.range("c", "t", "topic-x", from, to));
        verify(repository).findByClusterNameAndMetricTypeAndMetricKeyAndRecordedAtBetweenOrderByRecordedAtAsc(
                "c", "t", "topic-x", from, to);
        verify(repository, never())
                .findByClusterNameAndMetricTypeAndRecordedAtBetweenOrderByRecordedAtAsc(anyString(), anyString(), any(), any());
    }

    @Test
    void rangeWithoutKeyUsesClusterAndTypeOnly() {
        when(repository.findByClusterNameAndMetricTypeAndRecordedAtBetweenOrderByRecordedAtAsc(
                "c", "t", from, to)).thenReturn(List.of(snap(1.0)));

        assertEquals(1, store.range("c", "t", null, from, to).size());
        verify(repository).findByClusterNameAndMetricTypeAndRecordedAtBetweenOrderByRecordedAtAsc("c", "t", from, to);
    }

    @Test
    void windowMaxReturnsPeakOrZero() {
        when(repository.findByClusterNameAndMetricTypeAndRecordedAtBetweenOrderByRecordedAtAsc(
                "c", "t", from, to)).thenReturn(List.of(snap(3.0), snap(9.5), snap(5.0)));

        assertEquals(9.5, store.windowMax("c", "t", null, from, to));
        assertEquals(0.0, store.windowMax("c", "other", null, from, to));
    }

    @Test
    void greaterThanRangeDelegatesToRepository() {
        List<MetricsSnapshot> rows = List.of(snap(1.0));
        when(repository.findByClusterNameAndMetricTypeAndMetricValueGreaterThanAndRecordedAtBetweenOrderByRecordedAtAsc(
                "c", "t", 0.0, from, to)).thenReturn(rows);

        assertEquals(rows, store.greaterThanRange("c", "t", 0.0, from, to));
        verify(repository).findByClusterNameAndMetricTypeAndMetricValueGreaterThanAndRecordedAtBetweenOrderByRecordedAtAsc(
                "c", "t", 0.0, from, to);
    }
}
