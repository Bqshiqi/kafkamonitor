package cn.com.cintel.kafkamonitor.repository;

import cn.com.cintel.kafkamonitor.entity.InspectionItemConfig;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;

@Repository
public interface InspectionItemConfigRepository extends JpaRepository<InspectionItemConfig, Long> {

    Optional<InspectionItemConfig> findByItemCode(String itemCode);
}
