package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.service.admin.OpsPlanner.PartitionKey;
import cn.com.cintel.kafkamonitor.service.admin.OpsPlanner.ResetInput;
import cn.com.cintel.kafkamonitor.service.admin.OpsPlanner.ResetResult;
import cn.com.cintel.kafkamonitor.service.admin.OpsPlanner.TruncateResult;
import cn.com.cintel.kafkamonitor.service.admin.PartitionSnapshotReader.PartitionSnapshot;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** 纯函数单测：不依赖 Admin mock、DB 或时钟。 */
class OpsPlannerTest {

    @Test
    void clampOffsetConstrainsToEarliestAndLogEnd() {
        assertEquals(10L, OpsPlanner.clampOffset(10, 3, 100));
        assertEquals(100L, OpsPlanner.clampOffset(10, 250, 100));
        assertEquals(42L, OpsPlanner.clampOffset(10, 42, 100));
        assertEquals(10L, OpsPlanner.clampOffset(10, 10, 100));
        assertEquals(100L, OpsPlanner.clampOffset(10, 100, 100));
    }

    @Test
    void timestampFallbackOnlyWhenNoMessageAfterTimestamp() {
        assertEquals(10L, OpsPlanner.timestampFallback(10, -1));
        assertEquals(10L, OpsPlanner.timestampFallback(10, -100));
        assertEquals(55L, OpsPlanner.timestampFallback(10, 55));
    }

    @Test
    void buildResetPlanClampsOffsetAndBuildsRows() {
        List<ResetInput> inputs = List.of(
                new ResetInput(new PartitionKey("t", 0), 5, 10, 100, -1),
                new ResetInput(new PartitionKey("t", 1), 30, 20, 100, 60));

        ResetResult below = OpsPlanner.buildResetPlan("OFFSET", 3L, inputs);
        assertEquals(10L, below.rows().get(0).targetOffset());
        assertEquals("已收敛到 [earliest, logEnd] 区间", below.rows().get(0).note());
        assertEquals(95L, below.rows().get(0).currentLag());
        assertEquals(90L, below.rows().get(0).newLag());
        assertEquals(20L, below.rows().get(1).targetOffset());
        assertEquals(170L, below.totalNewLag());

        ResetResult above = OpsPlanner.buildResetPlan("OFFSET", 500L, inputs);
        assertEquals(100L, above.rows().get(0).targetOffset());
        assertEquals(0L, above.totalNewLag());

        ResetResult within = OpsPlanner.buildResetPlan("OFFSET", 50L, inputs);
        assertEquals(50L, within.rows().get(0).targetOffset());
        assertEquals("", within.rows().get(0).note());
        assertEquals(100L, within.totalNewLag());
    }

    @Test
    void buildResetPlanTimestampHasMessageAndFallbackBranches() {
        List<ResetInput> inputs = List.of(
                new ResetInput(new PartitionKey("t", 0), 5, 10, 100, -1),
                new ResetInput(new PartitionKey("t", 1), 20, 20, 100, 60));

        ResetResult result = OpsPlanner.buildResetPlan("TIMESTAMP", null, inputs);
        assertEquals(10L, result.rows().get(0).targetOffset());
        assertEquals("该时间之后无消息，回退到最早位点", result.rows().get(0).note());
        assertEquals(60L, result.rows().get(1).targetOffset());
        assertEquals("", result.rows().get(1).note());
        assertEquals(95L, result.rows().get(0).currentLag());
        assertEquals(130L, result.totalNewLag());

        Map<String, Object> rowMap = result.rows().get(0).toMap();
        assertEquals("t", rowMap.get("topic"));
        assertEquals(0, rowMap.get("partition"));
        assertEquals(5L, rowMap.get("currentOffset"));
        assertEquals(10L, rowMap.get("earliestOffset"));
        assertEquals(100L, rowMap.get("logEndOffset"));
    }

    @Test
    void buildTruncatePlanUsesSnapshotAndRequestValues() {
        List<PartitionSnapshot> snapshots = List.of(
                new PartitionSnapshot("t", 0, 1, List.of(1, 2), List.of(1, 2), 10, 100),
                new PartitionSnapshot("t", 1, 2, List.of(2, 3), List.of(2, 3), 0, 50));

        TruncateResult offsetPlan = OpsPlanner.buildTruncatePlan("OFFSET", null,
                Map.of(0, 500L), snapshots, Map.of());
        assertEquals("OFFSET", offsetPlan.effectiveMode());
        assertEquals(Map.of(0, 100L), offsetPlan.deleteBeforeOffsets());
        assertEquals(90L, offsetPlan.totalWillDelete());
        assertEquals(100L, offsetPlan.rows().get(0).get("targetOffset"));
        assertEquals("已收敛到 [earliest, logEnd] 区间", offsetPlan.rows().get(0).get("note"));
        assertEquals("未指定位点，跳过", offsetPlan.rows().get(1).get("note"));
        assertEquals(0L, offsetPlan.rows().get(1).get("willDelete"));

        TruncateResult keepLast = OpsPlanner.buildTruncatePlan("KEEP_LAST_N", 20L,
                Map.of(), snapshots, Map.of());
        assertEquals("KEEP_LAST_N", keepLast.effectiveMode());
        assertEquals(Map.of(0, 80L, 1, 30L), keepLast.deleteBeforeOffsets());
        assertEquals(100L, keepLast.totalWillDelete());
        assertEquals(1, keepLast.rows().get(0).get("leader"));
    }

    @Test
    void buildTruncatePlanTimestampSkipsWhenNoMessage() {
        List<PartitionSnapshot> snapshots = List.of(
                new PartitionSnapshot("t", 0, 1, List.of(1), List.of(1), 10, 100),
                new PartitionSnapshot("t", 1, 1, List.of(1), List.of(1), 0, 50));

        TruncateResult result = OpsPlanner.buildTruncatePlan("TIMESTAMP", null,
                Map.of(), snapshots, Map.of(0, -1L, 1, 25L));
        assertEquals("该时间之后无消息，跳过", result.rows().get(0).get("note"));
        assertNull(result.rows().get(0).get("targetOffset"));
        assertEquals(Map.of(1, 25L), result.deleteBeforeOffsets());
        assertEquals(25L, result.totalWillDelete());
    }

    @Test
    void balanceReplicasRotatesFromPartitionModBrokerCount() {
        List<Integer> brokers = List.of(1, 2, 3, 4);
        assertEquals(List.of(1, 2, 3), OpsPlanner.balanceReplicas(0, brokers, 3));
        assertEquals(List.of(2, 3, 4), OpsPlanner.balanceReplicas(1, brokers, 3));
        assertEquals(List.of(4, 1, 2, 3), OpsPlanner.balanceReplicas(3, brokers, 4));
        assertEquals(List.of(3, 4, 1), OpsPlanner.balanceReplicas(6, brokers, 3));
    }

    @Test
    void validateManualReassignRejectsDuplicatesAndUnknownBrokers() {
        List<Integer> brokers = List.of(1, 2, 3);
        assertTrue(OpsPlanner.validateManualReassign(List.of(2, 3), brokers));
        assertFalse(OpsPlanner.validateManualReassign(List.of(2, 2), brokers));
        assertFalse(OpsPlanner.validateManualReassign(List.of(2, 9), brokers));

        PartitionKey key = new PartitionKey("t", 1);
        IllegalArgumentException dup = assertThrows(IllegalArgumentException.class,
                () -> OpsPlanner.requireValidManualReassign(key, List.of(2, 2), brokers));
        assertTrue(dup.getMessage().contains("t-1 的副本列表存在重复 Broker"));
        IllegalArgumentException unknown = assertThrows(IllegalArgumentException.class,
                () -> OpsPlanner.requireValidManualReassign(key, List.of(2, 9), brokers));
        assertTrue(unknown.getMessage().contains("不在集群节点列表中"));
        assertDoesNotThrow(() -> OpsPlanner.requireValidManualReassign(key, List.of(3, 1), brokers));
    }

    @Test
    void reassignRowPreservesContract() {
        Map<String, Object> row = OpsPlanner.reassignRow(
                new PartitionKey("t", 2), List.of(1, 2), List.of(3, 4), true);
        assertEquals("t", row.get("topic"));
        assertEquals(2, row.get("partition"));
        assertEquals(List.of(1, 2), row.get("currentReplicas"));
        assertEquals(List.of(3, 4), row.get("newReplicas"));
        assertEquals(true, row.get("changed"));
    }
}
