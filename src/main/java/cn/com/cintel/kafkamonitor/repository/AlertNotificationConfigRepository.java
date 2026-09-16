package cn.com.cintel.kafkamonitor.repository;

import cn.com.cintel.kafkamonitor.entity.AlertNotificationConfig;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface AlertNotificationConfigRepository extends JpaRepository<AlertNotificationConfig, Long> {
    List<AlertNotificationConfig> findByEnabledTrue();
}
