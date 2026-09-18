package cn.com.cintel.kafkamonitor.repository;

import cn.com.cintel.kafkamonitor.entity.Permission;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
public interface PermissionRepository extends JpaRepository<Permission, Long> {
    List<Permission> findAllByOrderByPermGroupAscIdAsc();

    Optional<Permission> findByPermCode(String permCode);
}
