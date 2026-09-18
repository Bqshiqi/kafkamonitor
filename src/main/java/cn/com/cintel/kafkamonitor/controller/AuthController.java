package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.entity.User;
import cn.com.cintel.kafkamonitor.repository.UserRepository;
import cn.com.cintel.kafkamonitor.security.AuditService;
import cn.com.cintel.kafkamonitor.security.PermissionService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpSession;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.web.bind.annotation.*;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.*;

@RestController
@RequestMapping("/api/auth")
public class AuthController {

    /** 连续失败达到该次数即锁定 */
    private static final int MAX_FAILED_ATTEMPTS = 5;
    /** 锁定时长（分钟） */
    private static final int LOCK_MINUTES = 15;

    private final UserRepository userRepository;
    private final PermissionService permissionService;
    private final AuditService auditService;
    private final BCryptPasswordEncoder passwordEncoder = new BCryptPasswordEncoder();

    public AuthController(UserRepository userRepository,
                          PermissionService permissionService,
                          AuditService auditService) {
        this.userRepository = userRepository;
        this.permissionService = permissionService;
        this.auditService = auditService;
    }

    /**
     * 登录（含失败计数与账户锁定）
     */
    @PostMapping("/login")
    public Map<String, Object> login(@RequestBody Map<String, String> request,
                                     HttpSession session,
                                     HttpServletRequest httpRequest) {
        Map<String, Object> response = new HashMap<>();
        String username = request.get("username");
        String password = request.get("password");

        if (username == null || username.isBlank() || password == null || password.isBlank()) {
            return fail(response, "用户名和密码不能为空");
        }

        Optional<User> userOpt = userRepository.findByUsername(username);
        if (userOpt.isEmpty()) {
            auditService.logAs(null, username, "LOGIN_FAIL", "USER", username, null, "用户不存在", "FAIL", "用户名或密码错误");
            return fail(response, "用户名或密码错误");
        }

        User user = userOpt.get();

        // 锁定校验
        if (user.getLockedUntil() != null && user.getLockedUntil().isAfter(LocalDateTime.now())) {
            long mins = Math.max(1, Duration.between(LocalDateTime.now(), user.getLockedUntil()).toMinutes() + 1);
            auditService.logAs(user.getId(), username, "LOGIN_LOCKED", "USER", username, null, "账户锁定中", "FAIL", "账户已锁定");
            return fail(response, "账户已锁定，请 " + mins + " 分钟后重试");
        }

        if (!Boolean.TRUE.equals(user.getEnabled())) {
            auditService.logAs(user.getId(), username, "LOGIN_FAIL", "USER", username, null, "账户已禁用", "FAIL", "账户已被禁用");
            return fail(response, "账户已被禁用");
        }

        if (!passwordEncoder.matches(password, user.getPassword())) {
            int failed = (user.getFailedAttempts() == null ? 0 : user.getFailedAttempts()) + 1;
            if (failed >= MAX_FAILED_ATTEMPTS) {
                user.setFailedAttempts(0);
                user.setLockedUntil(LocalDateTime.now().plusMinutes(LOCK_MINUTES));
                userRepository.save(user);
                auditService.logAs(user.getId(), username, "LOGIN_LOCKED", "USER", username, null,
                        "连续失败 " + failed + " 次，锁定 " + LOCK_MINUTES + " 分钟", "FAIL", "账户被锁定");
                return fail(response, "连续失败 " + failed + " 次，账户已锁定 " + LOCK_MINUTES + " 分钟");
            }
            user.setFailedAttempts(failed);
            userRepository.save(user);
            auditService.logAs(user.getId(), username, "LOGIN_FAIL", "USER", username, null,
                    "密码错误(" + failed + "/" + MAX_FAILED_ATTEMPTS + ")", "FAIL", "用户名或密码错误");
            return fail(response, "用户名或密码错误，还可尝试 " + (MAX_FAILED_ATTEMPTS - failed) + " 次");
        }

        // 登录成功
        user.setFailedAttempts(0);
        user.setLockedUntil(null);
        user.setLastLoginTime(LocalDateTime.now());
        user.setLastLoginIp(clientIp(httpRequest));
        userRepository.save(user);

        Map<String, Object> sessionUser = new HashMap<>();
        sessionUser.put("id", user.getId());
        sessionUser.put("username", user.getUsername());
        sessionUser.put("nickname", user.getNickname() != null ? user.getNickname() : user.getUsername());
        session.setAttribute("user", sessionUser);

        auditService.logAs(user.getId(), username, "LOGIN_SUCCESS", "USER", username, null, "登录成功", "SUCCESS", null);

        response.put("success", true);
        response.put("message", "登录成功");
        response.put("data", Map.of(
                "username", user.getUsername(),
                "nickname", user.getNickname() != null ? user.getNickname() : user.getUsername(),
                "mustChangePassword", Boolean.TRUE.equals(user.getMustChangePassword())
        ));
        return response;
    }

    /**
     * 当前登录用户（含角色与权限，供前端做界面权限控制）
     */
    @GetMapping("/user")
    public Map<String, Object> currentUser(HttpSession session) {
        Map<String, Object> response = new HashMap<>();
        Object userObj = session.getAttribute("user");
        if (userObj == null) return fail(response, "未登录");

        Long userId = null;
        String username = null;
        String nickname = null;
        if (userObj instanceof Map<?, ?> m) {
            Object id = m.get("id");
            if (id instanceof Number n) userId = n.longValue();
            Object un = m.get("username");
            if (un != null) username = String.valueOf(un);
            Object nk = m.get("nickname");
            if (nk != null) nickname = String.valueOf(nk);
        }

        Map<String, Object> data = new HashMap<>();
        data.put("id", userId);
        data.put("username", username);
        data.put("nickname", nickname != null ? nickname : username);
        data.put("roles", userId != null ? permissionService.roleCodesOf(userId) : List.of());
        data.put("permissions", userId != null ? permissionService.permissionsOf(userId) : Set.of());
        response.put("success", true);
        response.put("data", data);
        return response;
    }

    /**
     * 修改本人密码
     */
    @PostMapping("/change-password")
    public Map<String, Object> changePassword(@RequestBody Map<String, String> body, HttpSession session) {
        Map<String, Object> response = new HashMap<>();
        Object userObj = session.getAttribute("user");
        if (userObj == null) return fail(response, "未登录");

        Long userId = null;
        if (userObj instanceof Map<?, ?> m && m.get("id") instanceof Number n) userId = n.longValue();
        if (userId == null) return fail(response, "未登录");

        Optional<User> opt = userRepository.findById(userId);
        if (opt.isEmpty()) return fail(response, "用户不存在");
        User user = opt.get();

        String oldPassword = body.get("oldPassword");
        String newPassword = body.get("newPassword");
        if (oldPassword == null || oldPassword.isBlank() || newPassword == null || newPassword.isBlank()) {
            return fail(response, "原密码和新密码不能为空");
        }
        if (!passwordEncoder.matches(oldPassword, user.getPassword())) {
            return fail(response, "原密码不正确");
        }
        if (passwordEncoder.matches(newPassword, user.getPassword())) {
            return fail(response, "新密码不能与原密码相同");
        }

        user.setPassword(passwordEncoder.encode(newPassword));
        user.setPasswordUpdatedAt(LocalDateTime.now());
        user.setMustChangePassword(false);
        userRepository.save(user);

        auditService.logAs(user.getId(), user.getUsername(), "PASSWORD_CHANGE", "USER", user.getUsername(), null, "修改本人密码", "SUCCESS", null);
        response.put("success", true);
        response.put("message", "密码修改成功");
        return response;
    }

    /**
     * 登出
     */
    @PostMapping("/logout")
    public Map<String, Object> logout(HttpSession session) {
        Map<String, Object> response = new HashMap<>();
        session.invalidate();
        response.put("success", true);
        response.put("message", "已退出登录");
        return response;
    }

    private Map<String, Object> fail(Map<String, Object> response, String error) {
        response.put("success", false);
        response.put("error", error);
        return response;
    }

    private String clientIp(HttpServletRequest request) {
        String xff = request.getHeader("X-Forwarded-For");
        if (xff != null && !xff.isBlank() && !"unknown".equalsIgnoreCase(xff)) {
            int comma = xff.indexOf(',');
            return comma > 0 ? xff.substring(0, comma).trim() : xff.trim();
        }
        return request.getRemoteAddr();
    }
}
