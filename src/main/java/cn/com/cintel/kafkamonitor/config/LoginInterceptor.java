package cn.com.cintel.kafkamonitor.config;

import cn.com.cintel.kafkamonitor.security.RouteAccessPolicy;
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

        String path = request.getRequestURI();
        if (RouteAccessPolicy.isPublicLoginPath(path) || RouteAccessPolicy.isStaticResource(path)) {
            return true;
        }

        // 检查登录状态
        if (session == null || session.getAttribute("user") == null) {
            RouteAccessPolicy.Denial denial = RouteAccessPolicy.unauthenticated(RouteAccessPolicy.isApi(path));
            if (denial.isJson()) {
                response.setStatus(denial.status());
                response.setContentType(RouteAccessPolicy.JSON_CONTENT_TYPE);
                response.getWriter().write(denial.body());
            } else {
                response.sendRedirect(denial.redirectUrl());
            }
            return false;
        }

        return true;
    }
}
