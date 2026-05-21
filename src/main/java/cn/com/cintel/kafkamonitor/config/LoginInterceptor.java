package cn.com.cintel.kafkamonitor.config;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.servlet.http.HttpSession;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

@Component
public class LoginInterceptor implements HandlerInterceptor {

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) throws Exception {
        HttpSession session = request.getSession(false);

        // 允许访问登录相关页面和API
        String path = request.getRequestURI();
        if (path.equals("/login") || path.equals("/api/auth/login") || path.equals("/api/auth/logout")) {
            return true;
        }

        // 允许静态资源
        if (path.startsWith("/css/") || path.startsWith("/js/") || path.startsWith("/images/") ||
                path.startsWith("/favicon.ico") || path.startsWith("/error")) {
            return true;
        }

        // 检查登录状态
        if (session == null || session.getAttribute("user") == null) {
            // API 请求返回 401
            if (path.startsWith("/api/")) {
                response.setStatus(401);
                response.setContentType("application/json;charset=UTF-8");
                response.getWriter().write("{\"success\":false,\"error\":\"未登录，请先登录\"}");
                return false;
            }
            // 页面请求重定向到登录页
            response.sendRedirect("/login");
            return false;
        }

        return true;
    }
}
