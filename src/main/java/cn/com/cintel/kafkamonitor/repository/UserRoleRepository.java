package cn.com.cintel.kafkamonitor.repository;

import cn.com.cintel.kafkamonitor.entity.UserRole;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Collection;
import java.util.List;

@Repository
public interface UserRoleRepository extends JpaRepository<UserRole, Long> {
    List<UserRole> findByUserId(Long userId);

    List<UserRole> findByUserIdIn(Collection<Long> userIds);

    void deleteByUserId(Long userId);

    long countByRoleId(Long roleId);
}
