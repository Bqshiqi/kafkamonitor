package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.security.RouteAccessPolicy;
import cn.com.cintel.kafkamonitor.security.RequirePermission;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;

@Controller
public class PageController {

    /**
     * 登录后统一进入「集群选择」门户页。
     * 注意：必须用 redirect 而不是 forward —— forward 会让浏览器地址栏停留在 "/"，
     * 导致前端按 pathname 判断"是否门户页"时失配。
     */
    @GetMapping("/")
    public String index() {
        return "redirect:/page/clusters";
    }

    /** 集群选择门户（登录后首屏）：选择集群进入监控，也可新建集群 */
    @GetMapping("/page/clusters")
    public String clustersPortalPage() {
        return "pages/clusters";
    }

    @GetMapping("/login")
    public String login() {
        return "login";
    }

    /** 集群节点列表已并入「集群总览」的「节点」页签，保留旧链接做重定向 */
    @GetMapping("/page/cluster")
    public String clusterPage() {
        return "redirect:/page/overview?tab=nodes";
    }

    /** Topic 管理页 */
    @GetMapping("/page/topics")
    public String topicsPage() {
        return "pages/topics";
    }

    @GetMapping("/page/consumers")
    public String consumersPage() {
        return "pages/consumers";
    }

    @GetMapping("/page/performance")
    public String performancePage() {
        return "pages/performance";
    }

    @GetMapping("/page/messages")
    public String messagesPage() {
        return "pages/messages";
    }

    @GetMapping("/page/producer")
    public String producerPage() {
        return "pages/producer";
    }

    /** 拓扑视图已下线，旧链接统一回到集群总览 */
    @GetMapping("/page/topology")
    public String topologyPage() {
        return "redirect:/page/overview";
    }

    @GetMapping("/page/producers")
    public String producersPage() {
        return "pages/producers";
    }

    @GetMapping("/page/monitor")
    public String monitorPage() {
        return "pages/monitor";
    }

    /** 集群配置页（需 cluster:manage） */
    @GetMapping("/page/cluster-config")
    @RequirePermission(RouteAccessPolicy.PAGE_PERM_CLUSTER_CONFIG)
    public String clusterConfigPage() {
        return "pages/cluster-config";
    }

    @GetMapping("/page/connect")
    public String connectPage() {
        return "pages/connect";
    }

    /** ACL 管理页（需 acl:view） */
    @GetMapping("/page/acl")
    @RequirePermission(RouteAccessPolicy.PAGE_PERM_ACL)
    public String aclPage() {
        return "pages/acl";
    }

    /** 集群总览：总览 / 节点 两个页签 */
    @GetMapping("/page/overview")
    public String overviewPage() {
        return "pages/overview";
    }

    @GetMapping("/page/alerts")
    public String alertsPage() {
        return "pages/alerts";
    }

    @GetMapping("/page/broker-health")
    public String brokerHealthPage() {
        return "pages/broker-health";
    }

    @GetMapping("/page/rebalance")
    public String rebalancePage() {
        return "pages/rebalance";
    }

    /** 巡检报告页（需 inspection:view） */
    @GetMapping("/page/inspection-report")
    @RequirePermission(RouteAccessPolicy.PAGE_PERM_INSPECTION_REPORT)
    public String inspectionReportPage() {
        return "pages/inspection-report";
    }

    /** 消费量统计页（需 consumption:view） */
    @GetMapping("/page/consumption-stat")
    @RequirePermission(RouteAccessPolicy.PAGE_PERM_CONSUMPTION_STAT)
    public String consumptionStatPage() {
        return "pages/consumption-stat";
    }

    /** 系统管理：用户管理（需 user:manage）。仅门户内嵌渲染，直达时回到门户对应视图 */
    @GetMapping("/page/users")
    @RequirePermission(RouteAccessPolicy.PAGE_PERM_USERS)
    public String usersPage(@RequestParam(value = "embed", required = false) String embed, Model model) {
        if (!"1".equals(embed)) return "redirect:/page/clusters?view=users";
        model.addAttribute("embed", true);
        return "pages/users";
    }

    /** 系统管理：角色权限（需 role:manage）。仅门户内嵌渲染，直达时回到门户对应视图 */
    @GetMapping("/page/roles")
    @RequirePermission(RouteAccessPolicy.PAGE_PERM_ROLES)
    public String rolesPage(@RequestParam(value = "embed", required = false) String embed, Model model) {
        if (!"1".equals(embed)) return "redirect:/page/clusters?view=roles";
        model.addAttribute("embed", true);
        return "pages/roles";
    }

    /** 系统管理：审计日志（需 audit:view）。仅门户内嵌渲染，直达时回到门户对应视图 */
    @GetMapping("/page/audit")
    @RequirePermission(RouteAccessPolicy.PAGE_PERM_AUDIT)
    public String auditPage(@RequestParam(value = "embed", required = false) String embed, Model model) {
        if (!"1".equals(embed)) return "redirect:/page/clusters?view=audit";
        model.addAttribute("embed", true);
        return "pages/audit";
    }
}
