package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.dto.BrokerInfo;
import cn.com.cintel.kafkamonitor.entity.BrokerNode;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Broker 探测状态合并与落库规则投影（纯 Java，无 Spring / Repository 调用，时间由调用方传入）。
 *
 * <p>收口 describeCluster 探测结果降级、DB 已知节点 ∪ 在线节点合并、status/host/port/rack 回退、
 * controller 标记与 BrokerNode 更新策略。唯一依赖为 {@link BrokerNode} 实体类型（仅在内存中构造/更新，
 * 不改 DB schema/entity，也不持久化）。
 */
public final class BrokerStateProjector {

    private BrokerStateProjector() {
    }

    /** 节点状态字面量（与 BrokerInfo / broker_node.status 契约一致） */
    public enum BrokerStatus {
        ONLINE("online"),
        OFFLINE("offline");

        private final String value;

        BrokerStatus(String value) {
            this.value = value;
        }

        public String value() {
            return value;
        }
    }

    /** typed 在线节点快照 */
    public record ProbeNode(int id, String host, int port, String rack) {
    }

    /**
     * typed 探测结果：{@code ok=false} 表示探测失败降级（全部节点离线、controller 清空）。
     * 失败时仍可携带 try 内已解析的部分节点，仅用于 host/port/rack 回退，与原实现一致。
     */
    public record ProbeResult(boolean ok, int controllerId, List<ProbeNode> nodes) {
        public static ProbeResult failed(List<ProbeNode> partialNodes) {
            return new ProbeResult(false, -1, partialNodes == null ? List.of() : partialNodes);
        }

        public static ProbeResult failed() {
            return failed(List.of());
        }
    }

    /** 投影输出：对外 BrokerInfo 列表 + 待落库 BrokerNode 列表（顺序一致） */
    public record Projection(List<BrokerInfo> brokers, List<BrokerNode> nodesToSave) {
    }

    /**
     * 合并探测结果与数据库已知节点，产出对外视图与待保存实体。
     */
    public static Projection project(String clusterName, ProbeResult probe,
                                     List<BrokerNode> dbNodes, LocalDateTime now) {
        Map<Integer, BrokerNode> dbNodeMap = new LinkedHashMap<>();
        if (dbNodes != null) {
            for (BrokerNode dbn : dbNodes) {
                if (dbn != null && dbn.getBrokerId() != null) {
                    dbNodeMap.put(dbn.getBrokerId(), dbn);
                }
            }
        }

        Map<Integer, ProbeNode> onlineNodeMap = new LinkedHashMap<>();
        boolean probeOk = probe != null && probe.ok();
        int controllerId = -1;
        if (probe != null) {
            controllerId = probe.controllerId();
            if (probe.nodes() != null) {
                for (ProbeNode node : probe.nodes()) {
                    if (node != null) {
                        onlineNodeMap.put(node.id(), node);
                    }
                }
            }
        }

        Set<Integer> allIds = new LinkedHashSet<>();
        allIds.addAll(dbNodeMap.keySet());
        allIds.addAll(onlineNodeMap.keySet());

        List<BrokerInfo> brokers = new ArrayList<>();
        List<BrokerNode> toSave = new ArrayList<>();
        for (Integer brokerId : allIds) {
            BrokerNode dbNode = dbNodeMap.get(brokerId);
            ProbeNode onlineNode = onlineNodeMap.get(brokerId);

            // 探测失败：全部节点置为离线；恢复后由下一次探测重新置为在线
            BrokerStatus status = (probeOk && onlineNode != null) ? BrokerStatus.ONLINE : BrokerStatus.OFFLINE;
            boolean isController = probeOk && brokerId == controllerId;

            // host/port/rack：在线优先取实时元数据，离线或探测失败保留数据库值
            String host;
            int port;
            String rack;
            if (onlineNode != null) {
                host = onlineNode.host();
                port = onlineNode.port();
                rack = onlineNode.rack();
            } else if (dbNode != null) {
                host = dbNode.getHost();
                port = dbNode.getPort();
                rack = dbNode.getRack();
            } else {
                host = "unknown";
                port = -1;
                rack = null;
            }

            brokers.add(BrokerInfo.builder()
                    .id(brokerId)
                    .host(host)
                    .port(port)
                    .rack(rack)
                    .status(status.value())
                    .controller(isController)
                    .build());

            toSave.add(nodeToSave(clusterName, brokerId, host, port, rack, status, isController, dbNode, now));
        }
        return new Projection(brokers, toSave);
    }

    /** 构建待保存的 BrokerNode：已有节点在线时更新全部字段，离线时只更新状态与时间。 */
    private static BrokerNode nodeToSave(String clusterName, int brokerId, String host,
                                         int port, String rack, BrokerStatus status,
                                         boolean isController, BrokerNode existing, LocalDateTime now) {
        if (existing != null) {
            if (status == BrokerStatus.ONLINE) {
                existing.setHost(host);
                existing.setPort(port);
                existing.setRack(rack);
                existing.setStatus(status.value());
                existing.setIsController(isController);
                existing.setLastCheckTime(now);
            } else {
                existing.setStatus(status.value());
                existing.setIsController(isController);
                existing.setLastCheckTime(now);
            }
            return existing;
        }
        return BrokerNode.builder()
                .clusterName(clusterName)
                .brokerId(brokerId)
                .host(host)
                .port(port)
                .rack(rack)
                .status(status.value())
                .isController(isController)
                .lastCheckTime(now)
                .build();
    }
}
