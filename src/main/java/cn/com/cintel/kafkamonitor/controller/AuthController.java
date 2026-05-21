package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.entity.User;
import cn.com.cintel.kafkamonitor.repository.UserRepository;
import jakarta.servlet.http.HttpSession;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

@RestController
@RequestMapping("/api/auth")
public class AuthController {

    private final UserRepository userRepository;
    private final BCryptPasswordEncoder passwordEncoder = new BCryptPasswordEncoder();

    public AuthController(UserRepository userRepository) {
        this.userRepository = userRepository;
    }

    /**
     * 登录
     */
    @PostMapping("/login")
    public Map<String, Object> login(@RequestBody Map<String, String> request, HttpSession session) {
        Map<String, Object> response = new HashMap<>();
        String username = request.get("username");
        String password = request.get("password");

        if (username == null || username.isBlank() || password == null || password.isBlank()) {
            response.put("success", false);
            response.put("error", "用户名和密码不能为空");
            return response;
        }

        Optional<User> userOpt = userRepository.findByUsername(username);
        if (userOpt.isEmpty()) {
            response.put("success", false);
            response.put("error", "用户名或密码错误");
            return response;
        }

        User user = userOpt.get();
        if (!user.getEnabled()) {
            response.put("success", false);
            response.put("error", "账户已被禁用");
            return response;
        }

        if (!passwordEncoder.matches(password, user.getPassword())) {
            response.put("success", false);
            response.put("error", "用户名或密码错误");
            return response;
        }

        // 登录成功，存入 session
        session.setAttribute("user", Map.of(
                "id", user.getId(),
                "username", user.getUsername(),
                "nickname", user.getNickname() != null ? user.getNickname() : user.getUsername()
        ));

        response.put("success", true);
        response.put("message", "登录成功");
        response.put("data", Map.of(
                "username", user.getUsername(),
                "nickname", user.getNickname() != null ? user.getNickname() : user.getUsername()
        ));
        return response;
    }

    /**
     * 获取当前登录用户
     */
    @GetMapping("/user")
    @SuppressWarnings("unchecked")
    public Map<String, Object> currentUser(HttpSession session) {
        Map<String, Object> response = new HashMap<>();
        Object userObj = session.getAttribute("user");

        if (userObj == null) {
            response.put("success", false);
            response.put("error", "未登录");
            return response;
        }

        response.put("success", true);
        response.put("data", userObj);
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
}
