package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.common.ApiResult;
import cn.com.cintel.kafkamonitor.entity.Permission;
import cn.com.cintel.kafkamonitor.entity.Role;
import cn.com.cintel.kafkamonitor.repository.PermissionRepository;
import cn.com.cintel.kafkamonitor.repository.RoleRepository;
import cn.com.cintel.kafkamonitor.repository.UserRoleRepository;
import cn.com.cintel.kafkamonitor.security.Audit;
import cn.com.cintel.kafkamonitor.security.PermCodes;
import cn.com.cintel.kafkamonitor.security.PermissionService;
import cn.com.cintel.kafkamonitor.security.RequirePermission;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.util.*;

/**
 * 角色与权限管理（需要 role:manage 权限）
 */
@RestController
@RequestMapping("/api/roles")
@RequirePermission(PermCodes.ROLE_MANAGE)
public class RoleController {

    private final RoleRepository roleRepository;
    private final PermissionRepository permissionRepository;
    private final UserRoleRepository userRoleRepository;
    private final PermissionService permissionService;

    public RoleController(RoleRepository roleRepository,
                          PermissionRepository permissionRepository,
                          UserRoleRepository userRoleRepository,
                          PermissionService permissionService) {
        this.roleRepository = roleRepository;
        this.permissionRepository = permissionRepository;
        this.userRoleRepository = userRoleRepository;
        this.permissionService = permissionService;
    }

    /** 全部权限点（角色权限矩阵用） */
    @GetMapping("/permissions")
    public ResponseEntity<ApiResult> allPermissions() {
        List<Map<String, Object>> list = permissionRepository.findAllByOrderByPermGroupAscIdAsc().stream().map(p -> {
            Map<String, Object> m = new HashMap<>();
            m.put("id", p.getId());
            m.put("permCode", p.getPermCode());
            m.put("permName", p.getPermName());
            m.put("permGroup", p.getPermGroup());
            return m;
        }).toList();
        return ResponseEntity.ok(ApiResult.ok(list));
    }

    @GetMapping
    public ResponseEntity<ApiResult> list() {
        List<Map<String, Object>> list = roleRepository.findAll().stream().map(this::toDto).toList();
        return ResponseEntity.ok(ApiResult.ok(list));
    }

    @PostMapping
    @Audit(action = "ROLE_CREATE", resourceType = "ROLE")
    public ResponseEntity<ApiResult> create(@RequestBody Map<String, Object> body) {
        String roleCode = str(body.get("roleCode"));
        String roleName = str(body.get("roleName"));
        if (roleCode == null || roleCode.isBlank()) return bad("角色编码不能为空");
        if (roleName == null || roleName.isBlank()) return bad("角色名称不能为空");
        if (roleRepository.existsByRoleCode(roleCode)) return bad("角色编码已存在: " + roleCode);

        Role saved = roleRepository.save(Role.builder()
                .roleCode(roleCode)
                .roleName(roleName)
                .description(str(body.get("description")))
                .builtin(false)
                .build());
        permissionService.setRolePermissions(saved.getId(), parseIds(body.get("permIds")));

        return ResponseEntity.ok(ApiResult.ok(
                toDto(roleRepository.findById(saved.getId()).orElse(saved)), "角色创建成功"));
    }

    @PutMapping("/{id}")
    @Audit(action = "ROLE_UPDATE", resourceType = "ROLE")
    public ResponseEntity<ApiResult> update(@PathVariable Long id, @RequestBody Map<String, Object> body) {
        Optional<Role> opt = roleRepository.findById(id);
        if (opt.isEmpty()) return bad("角色不存在");
        Role role = opt.get();

        if (Boolean.TRUE.equals(role.getBuiltin())) {
            return bad("内置角色不可修改，如需自定义请新建角色");
        }
        if (body.containsKey("roleName")) role.setRoleName(str(body.get("roleName")));
        if (body.containsKey("description")) role.setDescription(str(body.get("description")));
        roleRepository.save(role);
        if (body.containsKey("permIds")) {
            permissionService.setRolePermissions(id, parseIds(body.get("permIds")));
        }

        return ResponseEntity.ok(ApiResult.ok(
                toDto(roleRepository.findById(id).orElse(role)), "角色更新成功"));
    }

    @DeleteMapping("/{id}")
    @Audit(action = "ROLE_DELETE", resourceType = "ROLE")
    public ResponseEntity<ApiResult> delete(@PathVariable Long id) {
        Optional<Role> opt = roleRepository.findById(id);
        if (opt.isEmpty()) return bad("角色不存在");
        Role role = opt.get();
        if (Boolean.TRUE.equals(role.getBuiltin())) return bad("内置角色不可删除");
        long inUse = userRoleRepository.countByRoleId(id);
        if (inUse > 0) return bad("该角色已分配给 " + inUse + " 个用户，请先解除关联");

        permissionService.setRolePermissions(id, List.of());
        roleRepository.deleteById(id);
        return ResponseEntity.ok(ApiResult.ok(null, "角色已删除"));
    }

    // ==================== 辅助 ====================

    private Map<String, Object> toDto(Role role) {
        Map<String, Object> m = new HashMap<>();
        m.put("id", role.getId());
        m.put("roleCode", role.getRoleCode());
        m.put("roleName", role.getRoleName());
        m.put("description", role.getDescription());
        m.put("builtin", role.getBuiltin());
        m.put("userCount", userRoleRepository.countByRoleId(role.getId()));
        m.put("permissions", permissionService.permissionsOfRole(role.getId()));
        return m;
    }

    @SuppressWarnings("unchecked")
    private List<Long> parseIds(Object val) {
        if (val == null) return new ArrayList<>();
        List<Long> ids = new ArrayList<>();
        if (val instanceof Collection<?> col) {
            for (Object o : col) {
                if (o instanceof Number n) ids.add(n.longValue());
                else if (o != null && !String.valueOf(o).isBlank()) {
                    try { ids.add(Long.parseLong(String.valueOf(o))); } catch (NumberFormatException ignored) {}
                }
            }
        }
        return ids;
    }

    private String str(Object o) {
        return o == null ? null : String.valueOf(o);
    }

    private ResponseEntity<ApiResult> bad(String error) {
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST, error);
    }
}
