package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.service.KafkaAdminService;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.*;

class PartitionSnapshotReaderTest {

    private static final String CLUSTER = "c";

    private Admin admin;
    private PartitionSnapshotReader reader;

    @BeforeEach
    void setUp() {
        KafkaAdminService adminService = mock(KafkaAdminService.class);
        admin = mock(Admin.class);
        when(adminService.getAdminClient(CLUSTER)).thenReturn(admin);
        reader = new PartitionSnapshotReader(adminService);
    }

    @Test
    void describeUnpacksSnapshotsWithThreeAdminRoundtrips() throws Exception {
        Node n1 = new Node(1, "h1", 9092);
        Node n2 = new Node(2, "h2", 9092);
        TopicPartitionInfo p0 = new TopicPartitionInfo(0, n1, List.of(n1, n2), List.of(n1));
        TopicDescription desc = new TopicDescription("t", false, List.of(p0));
        DescribeTopicsResult describeResult = mock(DescribeTopicsResult.class);
        when(describeResult.allTopicNames()).thenReturn(KafkaFuture.completedFuture(Map.of("t", desc)));
        when(admin.describeTopics(anyCollection())).thenReturn(describeResult);

        TopicPartition tp = new TopicPartition("t", 0);
        ListOffsetsResult earliest = new ListOffsetsResult(Map.of(tp,
                KafkaFuture.completedFuture(new ListOffsetsResult.ListOffsetsResultInfo(10L, -1L, Optional.empty()))));
        ListOffsetsResult latest = new ListOffsetsResult(Map.of(tp,
                KafkaFuture.completedFuture(new ListOffsetsResult.ListOffsetsResultInfo(80L, -1L, Optional.empty()))));
        when(admin.listOffsets(anyMap())).thenReturn(earliest, latest);

        List<PartitionSnapshotReader.PartitionSnapshot> snapshots = reader.describe(CLUSTER, List.of("t"));

        assertEquals(1, snapshots.size());
        PartitionSnapshotReader.PartitionSnapshot s = snapshots.get(0);
        assertEquals("t", s.topic());
        assertEquals(0, s.partition());
        assertEquals(1, s.leader());
        assertEquals(List.of(1, 2), s.replicas());
        assertEquals(List.of(1), s.isr());
        assertEquals(10L, s.earliestOffset());
        assertEquals(80L, s.logEndOffset());
        verify(admin, times(2)).listOffsets(anyMap());
    }

    @Test
    void describeEmptyTopicsSkipsAdmin() throws Exception {
        assertTrue(reader.describe(CLUSTER, List.of()).isEmpty());
        verifyNoInteractions(admin);
    }
}
