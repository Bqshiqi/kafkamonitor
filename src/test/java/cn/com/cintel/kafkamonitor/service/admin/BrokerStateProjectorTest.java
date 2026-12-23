package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.dto.BrokerInfo;
import cn.com.cintel.kafkamonitor.entity.BrokerNode;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：不依赖 Admin / Repository / Spring Context，时钟由参数固定。 */
class BrokerStateProjectorTest {

    private static final String CLUSTER = "c1";
    private static final LocalDateTime NOW = LocalDateTime.of(2026, 12, 23, 10, 0);

    private static BrokerNode dbNode(int id, String host, int port, String rack, String status) {
        return BrokerNode.builder()
                .clusterName(CLUSTER).brokerId(id).host(host).port(port).rack(rack)
                .status(status).isController(false).build();
    }

    private static BrokerStateProjector.ProbeNode probeNode(int id, String host, int port, String rack) {
        return new BrokerStateProjector.ProbeNode(id, host, port, rack);
    }

    @Test
    void probeFailure_degradesAllDbNodesToOfflineAndKeepsHostPortRack() {
        BrokerNode db1 = dbNode(1, "h1", 9092, "r1", "online");
        BrokerNode db2 = dbNode(2, "h2", 9093, "r2", "offline");
        BrokerStateProjector.Projection p = BrokerStateProjector.project(
                CLUSTER, BrokerStateProjector.ProbeResult.failed(), Arrays.asList(db1, db2), NOW);

        assertEquals(2, p.brokers().size());
        assertEquals(2, p.nodesToSave().size());
        BrokerInfo b1 = p.brokers().get(0);
        assertEquals(1, b1.getId());
        assertEquals("h1", b1.getHost());
        assertEquals(9092, b1.getPort());
        assertEquals("r1", b1.getRack());
        assertEquals("offline", b1.getStatus());
        assertFalse(b1.isController());
        assertEquals("offline", db1.getStatus());
        assertEquals("h1", db1.getHost());
        assertEquals(NOW, db1.getLastCheckTime());
        assertEquals("offline", p.brokers().get(1).getStatus());
        assertEquals("h2", p.brokers().get(1).getHost());
        assertFalse(p.brokers().get(1).isController());
    }

    @Test
    void dbUnionOnline_mergesIdsAndAppliesFallbacksForNewNodes() {
        BrokerStateProjector.ProbeResult probe = new BrokerStateProjector.ProbeResult(
                true, 3, Collections.singletonList(probeNode(3, "h3", 9092, null)));
        BrokerNode db = dbNode(1, "h1", 9092, "r1", "online");
        BrokerStateProjector.Projection p = BrokerStateProjector.project(
                CLUSTER, probe, Collections.singletonList(db), NOW);

        // DB 已知节点在前、在线新增在后；不在在线集合中的 DB 节点离线
        assertEquals(Arrays.asList(1, 3), p.brokers().stream().map(BrokerInfo::getId).toList());
        assertEquals("offline", p.brokers().get(0).getStatus());
        assertEquals("online", p.brokers().get(1).getStatus());
        assertEquals("h3", p.brokers().get(1).getHost());
        assertEquals(9092, p.brokers().get(1).getPort());
        assertNull(p.brokers().get(1).getRack());
        assertTrue(p.brokers().get(1).isController());

        BrokerNode saved = p.nodesToSave().get(1);
        assertSame(saved, p.nodesToSave().get(1));
        assertEquals(CLUSTER, saved.getClusterName());
        assertEquals(3, saved.getBrokerId());
        assertEquals("h3", saved.getHost());
        assertEquals(9092, saved.getPort());
        assertEquals("online", saved.getStatus());
        assertEquals(Boolean.TRUE, saved.getIsController());
        assertEquals(NOW, saved.getLastCheckTime());

        // 探测失败且无在线节点时为空；DB 已知节点保留 host 并置离线
        BrokerStateProjector.Projection failed = BrokerStateProjector.project(
                CLUSTER, BrokerStateProjector.ProbeResult.failed(), Collections.emptyList(), NOW);
        assertEquals(0, failed.brokers().size());

        BrokerNode dbGhost = dbNode(9, "h9", 9092, "r9", "online");
        BrokerStateProjector.Projection offlineOnly = BrokerStateProjector.project(
                CLUSTER, BrokerStateProjector.ProbeResult.failed(), Collections.singletonList(dbGhost), NOW);
        assertEquals("offline", offlineOnly.brokers().get(0).getStatus());
        assertEquals("h9", offlineOnly.brokers().get(0).getHost());
        BrokerStateProjector.Projection onlineNew = BrokerStateProjector.project(
                CLUSTER, new BrokerStateProjector.ProbeResult(true, 9,
                        Collections.singletonList(probeNode(9, null, -1, null))),
                Collections.emptyList(), NOW);
        assertNull(onlineNew.brokers().get(0).getHost());
        assertEquals(-1, onlineNew.brokers().get(0).getPort());
        assertNull(onlineNew.brokers().get(0).getRack());
    }

    @Test
    void nodeRecovery_updatesAllFieldsAndControllerFlag() {
        BrokerNode db1 = dbNode(1, "old-host", 9092, "old-rack", "offline");
        BrokerStateProjector.Projection p = BrokerStateProjector.project(
                CLUSTER, new BrokerStateProjector.ProbeResult(true, 1,
                        Collections.singletonList(probeNode(1, "new-host", 19092, "new-rack"))),
                Collections.singletonList(db1), NOW);

        BrokerInfo b = p.brokers().get(0);
        assertEquals("online", b.getStatus());
        assertEquals("new-host", b.getHost());
        assertEquals(19092, b.getPort());
        assertEquals("new-rack", b.getRack());
        assertTrue(b.isController());

        BrokerNode saved = p.nodesToSave().get(0);
        assertSame(db1, saved);
        assertEquals("new-host", saved.getHost());
        assertEquals(19092, saved.getPort());
        assertEquals("new-rack", saved.getRack());
        assertEquals("online", saved.getStatus());
        assertEquals(Boolean.TRUE, saved.getIsController());
        assertEquals(NOW, saved.getLastCheckTime());
    }

    @Test
    void offlineNode_keepsDbHostPortRackAndClearsController() {
        BrokerNode db1 = dbNode(1, "h1", 9092, "r1", "online");
        db1.setIsController(true);
        BrokerStateProjector.Projection p = BrokerStateProjector.project(
                CLUSTER, new BrokerStateProjector.ProbeResult(true, 2,
                        Collections.singletonList(probeNode(2, "h2", 9093, "r2"))),
                Collections.singletonList(db1), NOW);

        BrokerInfo offline = p.brokers().get(0);
        assertEquals("offline", offline.getStatus());
        assertEquals("h1", offline.getHost());
        assertEquals(9092, offline.getPort());
        assertEquals("r1", offline.getRack());
        assertFalse(offline.isController());

        BrokerNode saved = p.nodesToSave().get(0);
        assertSame(db1, saved);
        assertEquals("h1", db1.getHost());
        assertEquals(9092, db1.getPort());
        assertEquals("r1", db1.getRack());
        assertEquals("offline", db1.getStatus());
        assertEquals(Boolean.FALSE, db1.getIsController());
        assertEquals(NOW, db1.getLastCheckTime());
        assertTrue(p.brokers().get(1).isController());
    }

    @Test
    void controllerFlag_onlySetWhenProbeOkAndIdMatches() {
        BrokerStateProjector.ProbeResult noController = new BrokerStateProjector.ProbeResult(
                true, -1, Collections.singletonList(probeNode(1, "h1", 9092, null)));
        BrokerStateProjector.Projection p = BrokerStateProjector.project(
                CLUSTER, noController, Collections.emptyList(), NOW);
        assertFalse(p.brokers().get(0).isController());
        assertEquals(Boolean.FALSE, p.nodesToSave().get(0).getIsController());

        BrokerStateProjector.ProbeResult failedWithPartial = BrokerStateProjector.ProbeResult.failed(
                List.of(probeNode(1, "h1", 9092, "r1")));
        BrokerStateProjector.Projection degraded = BrokerStateProjector.project(
                CLUSTER, failedWithPartial, Collections.emptyList(), NOW);
        assertEquals("offline", degraded.brokers().get(0).getStatus());
        assertEquals("h1", degraded.brokers().get(0).getHost());
        assertFalse(degraded.brokers().get(0).isController());
    }
}
