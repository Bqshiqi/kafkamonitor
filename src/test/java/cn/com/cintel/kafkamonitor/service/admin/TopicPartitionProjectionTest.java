package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.dto.ConsumerGroupInfo;
import cn.com.cintel.kafkamonitor.dto.TopicInfo;
import cn.com.cintel.kafkamonitor.service.admin.PartitionSnapshotReader.PartitionSnapshot;
import cn.com.cintel.kafkamonitor.service.admin.PartitionSnapshotReader.TopicSnapshot;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：分区投影函数、批量快照适配、null 口径与 TopologyAssembler 双 lag 语义保留。 */
class TopicPartitionProjectionTest {

    private static PartitionSnapshot snap(int partition, long earliest, long latest) {
        return new PartitionSnapshot("t", partition, 1, List.of(1, 2), List.of(1), earliest, latest);
    }

    private static TopicInfo.PartitionInfo part(int partition, int replicas, long earliest, long latest) {
        return TopicInfo.PartitionInfo.builder()
                .partition(partition).leader(1)
                .replicas(replicas > 0 ? List.of(1, 2).subList(0, replicas) : List.of())
                .isr(List.of(1)).earliestOffset(earliest).latestOffset(latest).build();
    }

    @Test
    void toPartitionInfosAdaptsBatchSnapshot() {
        TopicSnapshot snapshot = new TopicSnapshot(true,
                List.of(snap(0, 10L, 100L), snap(1, 20L, 80L)));
        List<TopicInfo.PartitionInfo> parts = TopicPartitionProjection.toPartitionInfos(snapshot.partitions());

        assertTrue(snapshot.internal());
        assertEquals(2, parts.size());
        assertEquals(0, parts.get(0).getPartition());
        assertEquals(10L, parts.get(0).getEarliestOffset());
        assertEquals(100L, parts.get(0).getLatestOffset());
        assertEquals(List.of(1, 2), parts.get(0).getReplicas());
        assertEquals(List.of(1), parts.get(1).getIsr());
        assertEquals(80L, parts.get(1).getLatestOffset());
    }

    @Test
    void projectionsGuardNullsAndKeepOriginalFormulas() {
        assertEquals(0, TopicPartitionProjection.partitionCount(null));
        assertEquals(0, TopicPartitionProjection.replicationFactor(null));
        assertEquals(0L, TopicPartitionProjection.totalMessages(null));
        assertEquals(0L, TopicPartitionProjection.totalAvailableMessages(null));
        assertEquals(0L, TopicPartitionProjection.partitionMessages(null));
        assertTrue(TopicPartitionProjection.toPartitionInfos(null).isEmpty());
        assertEquals(0, TopicPartitionProjection.replicationFactor(Arrays.asList(null, part(0, 0, 0, 5))));

        List<TopicInfo.PartitionInfo> parts = Arrays.asList(
                part(0, 2, 10L, 100L), part(1, 2, 20L, 80L), null);
        assertEquals(3, TopicPartitionProjection.partitionCount(parts));
        assertEquals(2, TopicPartitionProjection.replicationFactor(parts));
        assertEquals(180L, TopicPartitionProjection.totalMessages(parts));
        assertEquals(150L, TopicPartitionProjection.totalAvailableMessages(
                List.of(snap(0, 10L, 100L), snap(1, 20L, 80L))));
        assertEquals(0L, TopicPartitionProjection.partitionMessages(snap(0, 50L, 10L)));
    }

    @Test
    @SuppressWarnings("unchecked")
    void assemblerKeepsDualLagSemanticsAfterProjectionConvergence() {
        TopicInfo t = TopicInfo.builder().name("known").partitions(
                List.of(part(0, 2, 10L, 100L))).build();
        ConsumerGroupInfo g = ConsumerGroupInfo.builder()
                .groupId("g1").state("Stable")
                .offsets(List.of(
                        ConsumerGroupInfo.TopicOffsetInfo.builder()
                                .topic("known").partition(0).logEndOffset(100L).currentOffset(95L).lag(5L).build(),
                        ConsumerGroupInfo.TopicOffsetInfo.builder()
                                .topic("ghost").partition(0).logEndOffset(100L).currentOffset(90L).lag(10L).build()))
                .build();

        TopologyAssembler assembler = new TopologyAssembler();
        Map<String, Object> topology = assembler.toTopology(List.of(t), List.of(g));
        Map<String, Object> overview = assembler.toTopicsOverview(List.of(t), List.of(g));

        assertEquals(100L, ((List<Map<String, Object>>) topology.get("topics")).get(0).get("totalOffset"));
        assertEquals(100L, ((List<Map<String, Object>>) overview.get("topics")).get(0).get("totalMessages"));
        assertEquals(2, ((List<Map<String, Object>>) overview.get("topics")).get(0).get("replicationFactor"));
        assertEquals(15L, ((Map<String, Object>) topology.get("stats")).get("totalLag"));
        assertEquals(5L, ((Map<String, Object>) overview.get("stats")).get("totalLag"));
    }
}
