package cn.com.cintel.kafkamonitor.repository;

import cn.com.cintel.kafkamonitor.entity.Permission;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
public interface PermissionRepository extends JpaRepository<Permission, Long> {
    List<Permission> findAllByOrderByPermGroupAscIdAsc();

    Optional<Permission> findByPermCode(String permCode);

    /**
     * 按用户直接解析权限编码（一条 SQL）。
     *
     * <p>替代原有「user_role → role_permission → permission」三次查询，
     * 供拦截器在每个受保护请求上调用。
     */
    @Query("SELECT DISTINCT p.permCode FROM Permission p, RolePermission rp, UserRole ur "
            + "WHERE rp.permId = p.id AND ur.roleId = rp.roleId AND ur.userId = :userId")
    List<String> findPermCodesByUserId(@Param("userId") Long userId);
}
