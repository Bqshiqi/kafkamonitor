package cn.com.cintel.kafkamonitor.repository;

import cn.com.cintel.kafkamonitor.entity.InspectionItem;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Collection;
import java.util.List;

@Repository
public interface InspectionItemRepository extends JpaRepository<InspectionItem, Long> {

    /** 某报告的巡检项明细（按维度、ID 排序） */
    List<InspectionItem> findByReportIdOrderByCategoryAscIdAsc(Long reportId);

    void deleteByReportId(Long reportId);

    void deleteByReportIdIn(Collection<Long> reportIds);
}
