package cn.com.cintel.kafkamonitor.service.connect;

import cn.com.cintel.kafkamonitor.dto.ConnectorInfo;
import cn.com.cintel.kafkamonitor.dto.ConnectorPluginInfo;
import cn.com.cintel.kafkamonitor.dto.ConnectTestResult;

import java.util.List;
import java.util.Map;

/**
 * Kafka Connect REST API 的出站 port。
 *
 * <p>只暴露 typed 方法；clusterName / connectName 由调用方传入，URL 解析、地址归一、
 * 超时与 RestClient 构造全部内聚在 {@link DefaultConnectClient} 实现中。</p>
 */
public interface ConnectClient {

    /** 测试 Connect 连接，返回 typed 结果（含历史顶层字段）。 */
    ConnectTestResult testConnection(String cluster, String connect);

    /** 列出所有 Connector 名称。 */
    List<String> listConnectorNames(String cluster, String connect);

    /** 获取单个 Connector 详情（config + 状态 + tasks）。 */
    ConnectorInfo getConnectorDetail(String cluster, String connect, String connector);

    /** 创建 Connector，返回 Connect 原始响应。 */
    Map<String, Object> createConnector(String cluster, String connect, Map<String, Object> config);

    /** 更新 Connector 配置（完整覆盖式），返回 Connect 原始响应。 */
    Map<String, Object> updateConnectorConfig(String cluster, String connect,
                                              String connector, Map<String, Object> config);

    /** 删除 Connector。 */
    void deleteConnector(String cluster, String connect, String connector);

    /** 暂停 Connector。 */
    void pauseConnector(String cluster, String connect, String connector);

    /** 恢复 Connector。 */
    void resumeConnector(String cluster, String connect, String connector);

    /** 重启 Connector。 */
    void restartConnector(String cluster, String connect, String connector);

    /** 重启 Connector 内的某个 Task。 */
    void restartTask(String cluster, String connect, String connector, int taskId);

    /** 列出可用的 Connector 插件。 */
    List<ConnectorPluginInfo> listConnectorPlugins(String cluster, String connect);
}
