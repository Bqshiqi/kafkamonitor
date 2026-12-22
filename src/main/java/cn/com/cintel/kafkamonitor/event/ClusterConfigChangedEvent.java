package cn.com.cintel.kafkamonitor.event;

import java.util.function.Consumer;

/**
 * 集群连接配置发生变更的事件。
 * <p>由集群写路径发布；监听方据此失效各自的派生缓存。
 * 若集群改名，{@code oldClusterName} 为改名前的名称，需一并失效。
 */
public class ClusterConfigChangedEvent {

    private final String clusterName;
    private final String oldClusterName;

    public ClusterConfigChangedEvent(String clusterName) {
        this(clusterName, null);
    }

    public ClusterConfigChangedEvent(String clusterName, String oldClusterName) {
        this.clusterName = clusterName;
        this.oldClusterName = oldClusterName;
    }

    public String getClusterName() {
        return clusterName;
    }

    public String getOldClusterName() {
        return oldClusterName;
    }

    /**
     * 对本次配置变更需要失效的集群名依次执行动作：改名时先新名后旧名，
     * 未改名（{@code oldClusterName} 为 null 或与当前名相同）时仅处理当前名。
     */
    public void forEachAffectedName(Consumer<String> action) {
        action.accept(clusterName);
        if (oldClusterName != null && !oldClusterName.equals(clusterName)) {
            action.accept(oldClusterName);
        }
    }
}
