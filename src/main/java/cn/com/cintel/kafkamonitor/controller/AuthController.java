package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.common.ApiResult;
import cn.com.cintel.kafkamonitor.entity.User;
import cn.com.cintel.kafkamonitor.repository.UserRepository;
import cn.com.cintel.kafkamonitor.security.AuditService;
import cn.com.cintel.kafkamonitor.security.LoginPolicy;
import cn.com.cintel.kafkamonitor.security.PermissionService;
import cn.com.cintel.kafkamonitor.security.SessionUser;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpSession;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.web.bind.annotation.*;

import java.time.Clock;
import java.time.LocalDateTime;
import java.util.*;

@RestController
@RequestMapping("/api/auth")
public class AuthController {

    private final UserRepository userRepository;
    private final PermissionService permissionService;
    private final AuditService auditService;
    private final BCryptPasswordEncoder passwordEncoder = new BCryptPasswordEncoder();
    private final Clock clock;

    @Autowired
    public AuthController(UserRepository userRepository,
                          PermissionService permissionService,
                          AuditService auditService) {
        this(userRepository, permissionService, auditService, Clock.systemDefaultZone());
    }

    /** 测试构造器：注入可控时钟，避免 login 同轮多次读取系统时间。 */
    public AuthController(UserRepository userRepository,
                          PermissionService permissionService,
                          AuditService auditService,
                          Clock clock) {
        this.userRepository = userRepository;
        this.permissionService = permissionService;
        this.auditService = auditService;
        this.clock = clock;
    }

    /**
     * 登录（含失败计数与账户锁定）
     */
    @PostMapping("/login")
    public ApiResult login(@RequestBody Map<String, String> request,
                           HttpSession session,
                           HttpServletRequest httpRequest) {
        String username = request.get("username");
        String password = request.get("password");

        if (username == null || username.isBlank() || password == null || password.isBlank()) {
            return ApiResult.fail("用户名和密码不能为空");
        }

        Optional<User> userOpt = userRepository.findByUsername(username);
        if (userOpt.isEmpty()) {
            auditService.logAs(null, username, "LOGIN_FAIL", "USER", username, null, "用户不存在", "FAIL", "用户名或密码错误");
            return ApiResult.fail("用户名或密码错误");
        }

        User user = userOpt.get();
        LocalDateTime now = LocalDateTime.now(clock);
        LoginPolicy.Outcome outcome = LoginPolicy.evaluate(
                new LoginPolicy.State(user.getFailedAttempts(), user.getLockedUntil(), user.getEnabled()),
                () -> passwordEncoder.matches(password, user.getPassword()), now);

        if (outcome instanceof LoginPolicy.Outcome.Locked locked) {
            auditService.logAs(user.getId(), username, "LOGIN_LOCKED", "USER", username, null, "账户锁定中", "FAIL", "账户已锁定");
            return ApiResult.fail("账户已锁定，请 " + locked.remainingMinutes() + " 分钟后重试");
        }

        if (outcome instanceof LoginPolicy.Outcome.Disabled) {
            auditService.logAs(user.getId(), username, "LOGIN_FAIL", "USER", username, null, "账户已禁用", "FAIL", "账户已被禁用");
            return ApiResult.fail("账户已被禁用");
        }

        if (outcome instanceof LoginPolicy.Outcome.NewlyLocked newlyLocked) {
            user.setFailedAttempts(0);
            user.setLockedUntil(newlyLocked.lockUntil());
            userRepository.save(user);
            auditService.logAs(user.getId(), username, "LOGIN_LOCKED", "USER", username, null,
                    "连续失败 " + newlyLocked.failedAttempts() + " 次，锁定 " + newlyLocked.lockMinutes() + " 分钟", "FAIL", "账户被锁定");
            return ApiResult.fail("连续失败 " + newlyLocked.failedAttempts() + " 次，账户已锁定 " + newlyLocked.lockMinutes() + " 分钟");
        }

        if (outcome instanceof LoginPolicy.Outcome.Failed failed) {
            user.setFailedAttempts(failed.failedAttempts());
            userRepository.save(user);
            auditService.logAs(user.getId(), username, "LOGIN_FAIL", "USER", username, null,
                    "密码错误(" + failed.failedAttempts() + "/" + LoginPolicy.MAX_FAILED_ATTEMPTS + ")", "FAIL", "用户名或密码错误");
            return ApiResult.fail("用户名或密码错误，还可尝试 " + failed.remainingAttempts() + " 次");
        }

        // 登录成功
        user.setFailedAttempts(0);
        user.setLockedUntil(null);
        user.setLastLoginTime(now);
        user.setLastLoginIp(clientIp(httpRequest));
        userRepository.save(user);

        SessionUser sessionUser = new SessionUser(user.getId(), user.getUsername(),
                user.getNickname() != null ? user.getNickname() : user.getUsername());
        session.setAttribute("user", sessionUser);

        auditService.logAs(user.getId(), username, "LOGIN_SUCCESS", "USER", username, null, "登录成功", "SUCCESS", null);

        return ApiResult.ok(Map.of(
                "username", user.getUsername(),
                "nickname", user.getNickname() != null ? user.getNickname() : user.getUsername(),
                "mustChangePassword", Boolean.TRUE.equals(user.getMustChangePassword())
        ), "登录成功");
    }

    /**
     * 当前登录用户（含角色与权限，供前端做界面权限控制）
     */
    @GetMapping("/user")
    public ApiResult currentUser(HttpSession session) {
        SessionUser u = SessionUser.from(session.getAttribute("user"));
        if (u.isEmpty()) return ApiResult.fail("未登录");

        Long userId = u.id();
        Map<String, Object> data = new HashMap<>();
        data.put("id", userId);
        data.put("username", u.username());
        data.put("nickname", u.nickname());
        data.put("roles", userId != null ? permissionService.roleCodesOf(userId) : List.of());
        data.put("permissions", userId != null ? permissionService.permissionsOf(userId) : Set.of());
        return ApiResult.ok(data);
    }

    /**
     * 修改本人密码
     */
    @PostMapping("/change-password")
    public ApiResult changePassword(@RequestBody Map<String, String> body, HttpSession session) {
        Long userId = SessionUser.from(session.getAttribute("user")).id();
        if (userId == null) return ApiResult.fail("未登录");

        Optional<User> opt = userRepository.findById(userId);
        if (opt.isEmpty()) return ApiResult.fail("用户不存在");
        User user = opt.get();

        String oldPassword = body.get("oldPassword");
        String newPassword = body.get("newPassword");
        if (oldPassword == null || oldPassword.isBlank() || newPassword == null || newPassword.isBlank()) {
            return ApiResult.fail("原密码和新密码不能为空");
        }
        if (!passwordEncoder.matches(oldPassword, user.getPassword())) {
            return ApiResult.fail("原密码不正确");
        }
        if (passwordEncoder.matches(newPassword, user.getPassword())) {
            return ApiResult.fail("新密码不能与原密码相同");
        }

        user.setPassword(passwordEncoder.encode(newPassword));
        user.setPasswordUpdatedAt(LocalDateTime.now());
        user.setMustChangePassword(false);
        userRepository.save(user);

        auditService.logAs(user.getId(), user.getUsername(), "PASSWORD_CHANGE", "USER", user.getUsername(), null, "修改本人密码", "SUCCESS", null);
        return ApiResult.ok(null, "密码修改成功");
    }

    /**
     * 登出
     */
    @PostMapping("/logout")
    public ApiResult logout(HttpSession session) {
        session.invalidate();
        return ApiResult.ok(null, "已退出登录");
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
