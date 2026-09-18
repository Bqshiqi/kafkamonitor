package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.entity.Role;
import cn.com.cintel.kafkamonitor.entity.User;
import cn.com.cintel.kafkamonitor.repository.RoleRepository;
import cn.com.cintel.kafkamonitor.repository.UserRepository;
import cn.com.cintel.kafkamonitor.repository.UserRoleRepository;
import cn.com.cintel.kafkamonitor.security.Audit;
import cn.com.cintel.kafkamonitor.security.PermCodes;
import cn.com.cintel.kafkamonitor.security.PermissionService;
import cn.com.cintel.kafkamonitor.security.RequirePermission;
import jakarta.servlet.http.HttpSession;
import org.springframework.http.ResponseEntity;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.*;

/**
 * 用户管理（需要 user:manage 权限）
 */
@RestController
@RequestMapping("/api/users")
@RequirePermission(PermCodes.USER_MANAGE)
public class UserController {

    private final UserRepository userRepository;
    private final RoleRepository roleRepository;
    private final UserRoleRepository userRoleRepository;
    private final PermissionService permissionService;
    private final BCryptPasswordEncoder passwordEncoder = new BCryptPasswordEncoder();

    public UserController(UserRepository userRepository,
                          RoleRepository roleRepository,
                          UserRoleRepository userRoleRepository,
                          PermissionService permissionService) {
        this.userRepository = userRepository;
        this.roleRepository = roleRepository;
        this.userRoleRepository = userRoleRepository;
        this.permissionService = permissionService;
    }

    @GetMapping
    public ResponseEntity<Map<String, Object>> list() {
        List<Map<String, Object>> list = userRepository.findAll().stream().map(this::toDto).toList();
        Map<String, Object> r = ok();
        r.put("data", list);
        return ResponseEntity.ok(r);
    }

    @PostMapping
    @Audit(action = "USER_CREATE", resourceType = "USER")
    public ResponseEntity<Map<String, Object>> create(@RequestBody Map<String, Object> body) {
        String username = str(body.get("username"));
        String password = str(body.get("password"));
        if (username == null || username.isBlank()) return bad("用户名不能为空");
        if (password == null || password.isBlank()) return bad("密码不能为空");
        if (userRepository.existsByUsername(username)) return bad("用户名已存在: " + username);

        User user = User.builder()
                .username(username)
                .password(passwordEncoder.encode(password))
                .nickname(str(body.get("nickname")))
                .enabled(boolVal(body.get("enabled"), true))
                .mustChangePassword(boolVal(body.get("mustChangePassword"), false))
                .build();
        User saved = userRepository.save(user);

        List<Long> roleIds = parseIds(body.get("roleIds"));
        permissionService.setUserRoles(saved.getId(), roleIds);

        Map<String, Object> r = ok("用户创建成功");
        r.put("data", toDto(userRepository.findById(saved.getId()).orElse(saved)));
        return ResponseEntity.ok(r);
    }

    @PutMapping("/{id}")
    @Audit(action = "USER_UPDATE", resourceType = "USER")
    public ResponseEntity<Map<String, Object>> update(@PathVariable Long id, @RequestBody Map<String, Object> body,
                                                      HttpSession session) {
        Optional<User> opt = userRepository.findById(id);
        if (opt.isEmpty()) return bad("用户不存在");
        User user = opt.get();

        boolean newEnabled = body.containsKey("enabled") ? boolVal(body.get("enabled"), true) : Boolean.TRUE.equals(user.getEnabled());
        List<Long> newRoleIds = body.containsKey("roleIds") ? parseIds(body.get("roleIds"))
                : permissionService.rolesOf(id).stream().map(Role::getId).toList();

        // 保护最后一个管理员
        String guard = guardLastAdmin(user, newRoleIds, newEnabled);
        if (guard != null) return bad(guard);

        if (body.containsKey("nickname")) user.setNickname(str(body.get("nickname")));
        if (body.containsKey("enabled")) user.setEnabled(newEnabled);
        userRepository.save(user);
        permissionService.setUserRoles(id, newRoleIds);

        Map<String, Object> r = ok("用户更新成功");
        r.put("data", toDto(userRepository.findById(id).orElse(user)));
        return ResponseEntity.ok(r);
    }

    @DeleteMapping("/{id}")
    @Audit(action = "USER_DELETE", resourceType = "USER")
    public ResponseEntity<Map<String, Object>> delete(@PathVariable Long id, HttpSession session) {
        Optional<User> opt = userRepository.findById(id);
        if (opt.isEmpty()) return bad("用户不存在");
        User user = opt.get();

        Long self = sessionUserId(session);
        if (self != null && self.equals(id)) return bad("不能删除当前登录用户");

        if (isLastAdmin(user)) return bad("不能删除最后一个管理员");

        permissionService.setUserRoles(id, List.of());
        userRepository.deleteById(id);
        return ResponseEntity.ok(ok("用户已删除"));
    }

    @PostMapping("/{id}/reset-password")
    @Audit(action = "USER_RESET_PASSWORD", resourceType = "USER")
    public ResponseEntity<Map<String, Object>> resetPassword(@PathVariable Long id, @RequestBody Map<String, Object> body) {
        Optional<User> opt = userRepository.findById(id);
        if (opt.isEmpty()) return bad("用户不存在");
        String newPassword = str(body.get("newPassword"));
        if (newPassword == null || newPassword.isBlank()) return bad("新密码不能为空");

        User user = opt.get();
        user.setPassword(passwordEncoder.encode(newPassword));
        user.setPasswordUpdatedAt(LocalDateTime.now());
        user.setMustChangePassword(true);
        user.setFailedAttempts(0);
        user.setLockedUntil(null);
        userRepository.save(user);

        Map<String, Object> r = ok("密码已重置，用户下次登录需修改密码");
        return ResponseEntity.ok(r);
    }

    @PostMapping("/{id}/unlock")
    @Audit(action = "USER_UNLOCK", resourceType = "USER")
    public ResponseEntity<Map<String, Object>> unlock(@PathVariable Long id) {
        Optional<User> opt = userRepository.findById(id);
        if (opt.isEmpty()) return bad("用户不存在");
        User user = opt.get();
        user.setFailedAttempts(0);
        user.setLockedUntil(null);
        userRepository.save(user);
        return ResponseEntity.ok(ok("已解除锁定"));
    }

    // ==================== 辅助 ====================

    private Map<String, Object> toDto(User u) {
        Map<String, Object> m = new HashMap<>();
        m.put("id", u.getId());
        m.put("username", u.getUsername());
        m.put("nickname", u.getNickname());
        m.put("enabled", u.getEnabled());
        m.put("mustChangePassword", u.getMustChangePassword());
        m.put("lastLoginTime", u.getLastLoginTime());
        m.put("lastLoginIp", u.getLastLoginIp());
        m.put("locked", u.getLockedUntil() != null && u.getLockedUntil().isAfter(LocalDateTime.now()));
        m.put("lockedUntil", u.getLockedUntil());
        m.put("createTime", u.getCreateTime());

        List<Map<String, Object>> roles = permissionService.rolesOf(u.getId()).stream().map(r -> {
            Map<String, Object> rm = new HashMap<>();
            rm.put("id", r.getId());
            rm.put("roleCode", r.getRoleCode());
            rm.put("roleName", r.getRoleName());
            return rm;
        }).toList();
        m.put("roles", roles);
        m.put("roleIds", roles.stream().map(r -> r.get("id")).toList());
        return m;
    }

    private boolean isLastAdmin(User user) {
        Optional<Role> adminRole = roleRepository.findByRoleCode("ADMIN");
        if (adminRole.isEmpty()) return false;
        Long adminId = adminRole.get().getId();
        boolean isAdmin = permissionService.rolesOf(user.getId()).stream()
                .anyMatch(r -> adminId.equals(r.getId()));
        if (!isAdmin) return false;
        return userRoleRepository.countByRoleId(adminId) <= 1;
    }

    /** 校验是否会移除最后一个管理员，返回错误信息或 null */
    private String guardLastAdmin(User user, List<Long> newRoleIds, boolean newEnabled) {
        Optional<Role> adminRole = roleRepository.findByRoleCode("ADMIN");
        if (adminRole.isEmpty()) return null;
        Long adminId = adminRole.get().getId();
        boolean currentlyAdmin = permissionService.rolesOf(user.getId()).stream().anyMatch(r -> adminId.equals(r.getId()));
        if (!currentlyAdmin) return null;
        boolean stillAdmin = newRoleIds.contains(adminId) && newEnabled;
        if (!stillAdmin && userRoleRepository.countByRoleId(adminId) <= 1) {
            return "该用户是最后一个管理员，不能移除其管理员角色或禁用";
        }
        return null;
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

    private Long sessionUserId(HttpSession session) {
        Object obj = session.getAttribute("user");
        if (obj instanceof Map<?, ?> m && m.get("id") instanceof Number n) return n.longValue();
        return null;
    }

    private String str(Object o) {
        return o == null ? null : String.valueOf(o);
    }

    private Boolean boolVal(Object o, boolean def) {
        if (o == null) return def;
        if (o instanceof Boolean b) return b;
        return Boolean.parseBoolean(String.valueOf(o));
    }

    private Map<String, Object> ok() {
        Map<String, Object> r = new HashMap<>();
        r.put("success", true);
        return r;
    }

    private Map<String, Object> ok(String message) {
        Map<String, Object> r = ok();
        r.put("message", message);
        return r;
    }

    private ResponseEntity<Map<String, Object>> bad(String error) {
        Map<String, Object> r = new HashMap<>();
        r.put("success", false);
        r.put("error", error);
        return ResponseEntity.badRequest().body(r);
    }
}
