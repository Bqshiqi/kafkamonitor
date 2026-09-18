package cn.com.cintel.kafkamonitor.security;

import cn.com.cintel.kafkamonitor.entity.Permission;
import cn.com.cintel.kafkamonitor.entity.Role;
import cn.com.cintel.kafkamonitor.entity.RolePermission;
import cn.com.cintel.kafkamonitor.entity.UserRole;
import cn.com.cintel.kafkamonitor.repository.PermissionRepository;
import cn.com.cintel.kafkamonitor.repository.RolePermissionRepository;
import cn.com.cintel.kafkamonitor.repository.RoleRepository;
import cn.com.cintel.kafkamonitor.repository.UserRoleRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * RBAC 权限解析：用户 → 角色 → 权限。
 */
@Service
public class PermissionService {

    private final UserRoleRepository userRoleRepository;
    private final RoleRepository roleRepository;
    private final RolePermissionRepository rolePermissionRepository;
    private final PermissionRepository permissionRepository;

    public PermissionService(UserRoleRepository userRoleRepository,
                             RoleRepository roleRepository,
                             RolePermissionRepository rolePermissionRepository,
                             PermissionRepository permissionRepository) {
        this.userRoleRepository = userRoleRepository;
        this.roleRepository = roleRepository;
        this.rolePermissionRepository = rolePermissionRepository;
        this.permissionRepository = permissionRepository;
    }

    /** 用户拥有的角色 */
    public List<Role> rolesOf(Long userId) {
        if (userId == null) return List.of();
        List<Long> roleIds = userRoleRepository.findByUserId(userId).stream()
                .map(UserRole::getRoleId).distinct().toList();
        if (roleIds.isEmpty()) return List.of();
        return roleRepository.findByIdIn(roleIds);
    }

    /** 用户拥有的角色编码 */
    public List<String> roleCodesOf(Long userId) {
        return rolesOf(userId).stream().map(Role::getRoleCode).toList();
    }

    /** 用户拥有的权限编码集合 */
    public Set<String> permissionsOf(Long userId) {
        if (userId == null) return Set.of();
        List<Long> roleIds = userRoleRepository.findByUserId(userId).stream()
                .map(UserRole::getRoleId).distinct().toList();
        if (roleIds.isEmpty()) return Set.of();
        List<Long> permIds = rolePermissionRepository.findByRoleIdIn(roleIds).stream()
                .map(RolePermission::getPermId).distinct().toList();
        if (permIds.isEmpty()) return Set.of();
        return permissionRepository.findAllById(permIds).stream()
                .map(Permission::getPermCode).collect(Collectors.toCollection(HashSet::new));
    }

    /** 角色拥有的权限编码 */
    public List<String> permissionsOfRole(Long roleId) {
        List<Long> permIds = rolePermissionRepository.findByRoleId(roleId).stream()
                .map(RolePermission::getPermId).distinct().toList();
        if (permIds.isEmpty()) return List.of();
        return permissionRepository.findAllById(permIds).stream()
                .map(Permission::getPermCode).toList();
    }

    /** 重置用户角色 */
    @Transactional
    public void setUserRoles(Long userId, List<Long> roleIds) {
        userRoleRepository.deleteByUserId(userId);
        if (roleIds != null) {
            for (Long roleId : roleIds) {
                if (roleId != null) userRoleRepository.save(UserRole.builder().userId(userId).roleId(roleId).build());
            }
        }
    }

    /** 重置角色权限 */
    @Transactional
    public void setRolePermissions(Long roleId, List<Long> permIds) {
        rolePermissionRepository.deleteByRoleId(roleId);
        if (permIds != null) {
            for (Long permId : permIds) {
                if (permId != null) rolePermissionRepository.save(RolePermission.builder().roleId(roleId).permId(permId).build());
            }
        }
    }

    /** 用户是否拥有任一角色编码 */
    public boolean hasRole(Long userId, String roleCode) {
        return roleCodesOf(userId).contains(roleCode);
    }
}
