package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.config.ClusterConnectionConfig;
import cn.com.cintel.kafkamonitor.event.ClusterConfigChangedEvent;
import org.apache.kafka.clients.admin.Admin;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class KafkaAdminService {

    private final ClusterConnectionConfig connectionConfig;
    private final Map<String, Admin> adminCache = new ConcurrentHashMap<>();

    public KafkaAdminService(ClusterConnectionConfig connectionConfig) {
        this.connectionConfig = connectionConfig;
    }

    /**
     * 获取 Admin 客户端，优先从数据库读取连接配置，其次使用配置文件。
     * 方法名保留以最小化调用点改动，返回类型改为 Kafka 自带的 Admin 接口。
     */
    public Admin getAdminClient(String clusterName) {
        return adminCache.computeIfAbsent(clusterName,
                name -> createAdmin(connectionConfig.adminProperties(name)));
    }

    /**
     * 内部 seam：仅用于测试注入 mock Admin，不暴露到对外接口。
     */
    protected Admin createAdmin(Properties props) {
        return Admin.create(props);
    }

    /**
     * 关闭指定集群的 Admin 客户端。由集群变更事件监听器调用。
     */
    public void closeAdminClient(String clusterName) {
        Admin admin = adminCache.remove(clusterName);
        if (admin != null) {
            admin.close();
        }
    }

    /** 集群变更时失效派生缓存；改名时旧名与新名都要清理。 */
    @EventListener
    public void onClusterConfigChanged(ClusterConfigChangedEvent event) {
        String oldName = event.getOldClusterName();
        if (oldName != null && !oldName.equals(event.getClusterName())) {
            closeAdminClient(oldName);
        }
        closeAdminClient(event.getClusterName());
    }
}
