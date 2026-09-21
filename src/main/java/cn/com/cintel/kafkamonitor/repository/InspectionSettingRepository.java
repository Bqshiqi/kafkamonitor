package cn.com.cintel.kafkamonitor.repository;

import cn.com.cintel.kafkamonitor.entity.InspectionSetting;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface InspectionSettingRepository extends JpaRepository<InspectionSetting, String> {
}
