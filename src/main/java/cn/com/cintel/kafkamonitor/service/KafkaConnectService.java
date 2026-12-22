package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.dto.ConnectTestResult;
import cn.com.cintel.kafkamonitor.dto.ConnectorInfo;
import cn.com.cintel.kafkamonitor.dto.ConnectorPluginInfo;
import cn.com.cintel.kafkamonitor.entity.ConnectCluster;
import cn.com.cintel.kafkamonitor.service.connect.ConnectClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Kafka Connect 监控服务（编排层）。
 *
 * <p>URL 解析、超时与 HTTP 客户端构造已下沉到 {@link ConnectClient}；本类只负责编排
 * （如 listConnectors 的逐项降级）与 Connect 实例 CRUD 的 400/500 状态映射。</p>
 */
@Service
public class KafkaConnectService {

    private static final Logger log = LoggerFactory.getLogger(KafkaConnectService.class);

    private final ConnectClient connectClient;
    /** 仅供 Connect 实例 CRUD 使用（不迁移 ConnectClusterService 本身）。 */
    private final ConnectClusterService connectClusterService;

    public KafkaConnectService(ConnectClient connectClient,
                               ConnectClusterService connectClusterService) {
        this.connectClient = connectClient;
        this.connectClusterService = connectClusterService;
    }

    // ==================== Connect 实例 CRUD（400/500 状态映射） ====================

    /** 创建 Connect 实例；业务异常映射 400，其它异常映射 500。 */
    public ConnectCluster createConnectCluster(String clusterName, ConnectCluster connect) {
        try {
            connect.setClusterName(clusterName);
            return connectClusterService.create(connect);
        } catch (RuntimeException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, e.getMessage());
        } catch (Exception e) {
            throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR, e.getMessage());
        }
    }

    /** 更新 Connect 实例；业务异常映射 400，其它异常映射 500。 */
    public ConnectCluster updateConnectCluster(Long id, Map<String, Object> updates) {
        try {
            return connectClusterService.update(id, updates);
        } catch (RuntimeException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, e.getMessage());
        } catch (Exception e) {
            throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR, e.getMessage());
        }
    }

    /** 删除 Connect 实例；业务异常映射 400，其它异常映射 500。 */
    public void deleteConnectCluster(Long id) {
        try {
            connectClusterService.delete(id);
        } catch (RuntimeException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, e.getMessage());
        } catch (Exception e) {
            throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR, e.getMessage());
        }
    }

    // ==================== Connector 管理（委托 port） ====================

    /** 测试 Connect 连接 */
    public ConnectTestResult testConnection(String clusterName, String connectName) {
        return connectClient.testConnection(clusterName, connectName);
    }

    /** 列出所有 Connector 名称 */
    public List<String> listConnectorNames(String clusterName, String connectName) {
        return connectClient.listConnectorNames(clusterName, connectName);
    }

    /** 列出所有 Connector（含状态），逐项降级保留在编排层 */
    public List<ConnectorInfo> listConnectors(String clusterName, String connectName) {
        List<String> names = listConnectorNames(clusterName, connectName);
        List<ConnectorInfo> result = new ArrayList<>();
        for (String name : names) {
            try {
                result.add(getConnectorDetail(clusterName, connectName, name));
            } catch (Exception e) {
                log.warn("获取 Connector {} 详情失败: {}", name, e.getMessage());
            }
        }
        return result;
    }

    /** 获取单个 Connector 详情（config + 状态 + tasks） */
    public ConnectorInfo getConnectorDetail(String clusterName, String connectName, String name) {
        return connectClient.getConnectorDetail(clusterName, connectName, name);
    }

    /** 创建 Connector */
    public Map<String, Object> createConnector(String clusterName, String connectName, Map<String, Object> config) {
        return connectClient.createConnector(clusterName, connectName, config);
    }

    /** 更新 Connector 配置（完整覆盖式） */
    public Map<String, Object> updateConnectorConfig(String clusterName, String connectName, String name, Map<String, Object> config) {
        return connectClient.updateConnectorConfig(clusterName, connectName, name, config);
    }

    /** 删除 Connector */
    public void deleteConnector(String clusterName, String connectName, String name) {
        connectClient.deleteConnector(clusterName, connectName, name);
    }

    /** 暂停 Connector */
    public void pauseConnector(String clusterName, String connectName, String name) {
        connectClient.pauseConnector(clusterName, connectName, name);
    }

    /** 恢复 Connector */
    public void resumeConnector(String clusterName, String connectName, String name) {
        connectClient.resumeConnector(clusterName, connectName, name);
    }

    /** 重启 Connector */
    public void restartConnector(String clusterName, String connectName, String name) {
        connectClient.restartConnector(clusterName, connectName, name);
    }

    /** 重启 Connector 内的某个 Task */
    public void restartTask(String clusterName, String connectName, String name, int taskId) {
        connectClient.restartTask(clusterName, connectName, name, taskId);
    }

    /** 列出可用的 Connector 插件 */
    public List<ConnectorPluginInfo> listConnectorPlugins(String clusterName, String connectName) {
        return connectClient.listConnectorPlugins(clusterName, connectName);
    }
}
