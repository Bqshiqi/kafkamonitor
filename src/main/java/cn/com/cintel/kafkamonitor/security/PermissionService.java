package cn.com.cintel.kafkamonitor.security;

import cn.com.cintel.kafkamonitor.entity.Permission;
import cn.com.cintel.kafkamonitor.entity.Role;
import cn.com.cintel.kafkamonitor.entity.RolePermission;
import cn.com.cintel.kafkamonitor.entity.UserRole;
import cn.com.cintel.kafkamonitor.repository.PermissionRepository;
import cn.com.cintel.kafkamonitor.repository.RolePermissionRepository;
import cn.com.cintel.kafkamonitor.repository.RoleRepository;
import cn.com.cintel.kafkamonitor.repository.UserRoleRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;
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

    /** 权限解析缓存有效期（毫秒）：拦截器每个受保护请求都要鉴权，短缓存避免高频打库 */
    private static final long PERM_CACHE_MS = 60_000L;

    /** 权限缓存（userId → 权限集合 + 过期时间），角色/权限变更时主动失效 */
    private final Map<Long, CachedPerms> permCache = new ConcurrentHashMap<>();
    private final LongSupplier clock;

    private record CachedPerms(Set<String> perms, long expireAt) {}

    /** Spring 使用的主构造器，默认以系统时钟计时（与 ADR-0009 ClusterScopedCache 假时钟模式一致）。 */
    @Autowired
    public PermissionService(UserRoleRepository userRoleRepository,
                             RoleRepository roleRepository,
                             RolePermissionRepository rolePermissionRepository,
                             PermissionRepository permissionRepository) {
        this(userRoleRepository, roleRepository, rolePermissionRepository, permissionRepository,
                System::currentTimeMillis);
    }

    /** 测试构造器：注入假时钟，使 TTL 命中/过期可确定地单测。 */
    PermissionService(UserRoleRepository userRoleRepository,
                      RoleRepository roleRepository,
                      RolePermissionRepository rolePermissionRepository,
                      PermissionRepository permissionRepository,
                      LongSupplier clock) {
        this.userRoleRepository = userRoleRepository;
        this.roleRepository = roleRepository;
        this.rolePermissionRepository = rolePermissionRepository;
        this.permissionRepository = permissionRepository;
        this.clock = clock;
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

    /**
     * 用户拥有的权限编码集合。
     *
     * <p>拦截器在每个受保护请求上都会调用本方法，因此做了两级优化：
     * <ol>
     *   <li>用一条 JOIN 查询（{@link PermissionRepository#findPermCodesByUserId}）替代
     *       原先的「用户角色 → 角色权限 → 权限」三次查询；</li>
     *   <li>结果按用户缓存 {@link #PERM_CACHE_MS}，角色调整时主动失效（见
     *       {@link #setUserRoles} / {@link #setRolePermissions}）。</li>
     * </ol>
     */
    public Set<String> permissionsOf(Long userId) {
        if (userId == null) return Set.of();
        long nowMs = clock.getAsLong();
        CachedPerms cached = permCache.get(userId);
        if (cached != null && cached.expireAt > nowMs) {
            return cached.perms;
        }
        Set<String> perms = Set.copyOf(permissionRepository.findPermCodesByUserId(userId));
        permCache.put(userId, new CachedPerms(perms, nowMs + PERM_CACHE_MS));
        return perms;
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
        // 该用户的权限可能变化，失效其缓存
        if (userId != null) permCache.remove(userId);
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
        // 角色影响其下全部用户，整体失效
        permCache.clear();
    }

    /** 用户是否拥有任一角色编码 */
    public boolean hasRole(Long userId, String roleCode) {
        return roleCodesOf(userId).contains(roleCode);
    }
}
