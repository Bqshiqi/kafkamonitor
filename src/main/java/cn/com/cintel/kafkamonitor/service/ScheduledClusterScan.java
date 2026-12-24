package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.entity.KafkaCluster;

import java.util.List;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * 定时集群扫描失败隔离骨架（ADR-0079）：逐集群 try/catch 隔离 + 失败回调。
 *
 * <p>纯 Java 本地执行器：仅依赖 Java 标准库与 {@link KafkaCluster} 类型，
 * 无 Spring / DB / 事务依赖。集群列表读取与各处事务边界、日志文案仍留在调用方。
 */
public final class ScheduledClusterScan {

    private ScheduledClusterScan() {
    }

    /**
     * 逐集群执行 {@code action}；单个集群抛出 {@link Exception} 时交由 {@code onFailure}
     * 处理并继续后续集群，保证一轮扫描不被单点故障中断。
     *
     * @param clusters  待扫描的启用集群列表
     * @param action    接收集群名的单集群动作
     * @param onFailure 失败回调：(集群名, 异常)
     */
    public static void run(List<KafkaCluster> clusters,
                           Consumer<String> action,
                           BiConsumer<String, Exception> onFailure) {
        for (KafkaCluster cluster : clusters) {
            String clusterName = cluster.getClusterName();
            try {
                action.accept(clusterName);
            } catch (Exception e) {
                onFailure.accept(clusterName, e);
            }
        }
    }
}
