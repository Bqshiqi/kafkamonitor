package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.entity.ConnectCluster;
import cn.com.cintel.kafkamonitor.repository.ConnectClusterRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Kafka Connect 集群实例管理
 */
@Service
public class ConnectClusterService {

    private final ConnectClusterRepository repository;

    public ConnectClusterService(ConnectClusterRepository repository) {
        this.repository = repository;
    }

    /** 按 Kafka 集群名称查询所有 Connect 实例 */
    public List<ConnectCluster> listByCluster(String clusterName) {
        return repository.findByClusterName(clusterName);
    }

    /** 按 Connect 实例名称查询 */
    public Optional<ConnectCluster> getByConnectName(String connectName) {
        return repository.findByConnectName(connectName);
    }

    /** 创建 Connect 实例 */
    @Transactional
    public ConnectCluster create(ConnectCluster connect) {
        if (repository.existsByConnectName(connect.getConnectName())) {
            throw new RuntimeException("Connect 实例名称已存在: " + connect.getConnectName());
        }
        return repository.save(connect);
    }

    /** 更新 Connect 实例 */
    @Transactional
    public ConnectCluster update(Long id, Map<String, Object> updates) {
        ConnectCluster connect = repository.findById(id)
                .orElseThrow(() -> new RuntimeException("Connect 实例不存在: " + id));

        if (updates.containsKey("connectName")) {
            String newName = (String) updates.get("connectName");
            if (!newName.equals(connect.getConnectName()) && repository.existsByConnectName(newName)) {
                throw new RuntimeException("Connect 实例名称已存在: " + newName);
            }
            connect.setConnectName(newName);
        }
        if (updates.containsKey("clusterName")) {
            connect.setClusterName((String) updates.get("clusterName"));
        }
        if (updates.containsKey("connectUrl")) {
            connect.setConnectUrl((String) updates.get("connectUrl"));
        }
        if (updates.containsKey("enabled")) {
            connect.setEnabled((Boolean) updates.get("enabled"));
        }
        if (updates.containsKey("remark")) {
            connect.setRemark((String) updates.get("remark"));
        }
        return repository.save(connect);
    }

    /** 删除 Connect 实例 */
    @Transactional
    public void delete(Long id) {
        if (!repository.existsById(id)) {
            throw new RuntimeException("Connect 实例不存在: " + id);
        }
        repository.deleteById(id);
    }
}
