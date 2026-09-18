package cn.com.cintel.kafkamonitor.repository;

import cn.com.cintel.kafkamonitor.entity.AlertRule;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface AlertRuleRepository extends JpaRepository<AlertRule, Long> {
    List<AlertRule> findByEnabledTrue();

    /** 按适用集群范围查询（用于「仅显示当前集群」：传入 当前集群名 + "ALL"） */
    List<AlertRule> findByClusterScopeIn(List<String> clusterScopes);
}
