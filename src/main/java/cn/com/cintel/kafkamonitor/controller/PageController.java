package cn.com.cintel.kafkamonitor.controller;

import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;

@Controller
public class PageController {

    @GetMapping("/")
    public String index() {
        return "forward:/page/cluster";
    }

    @GetMapping("/login")
    public String login() {
        return "login";
    }

    @GetMapping("/page/cluster")
    public String clusterPage() {
        return "pages/cluster";
    }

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

    /** 拓扑图已合并进「集群总览」，保留旧链接做重定向 */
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

    @GetMapping("/page/cluster-config")
    public String clusterConfigPage() {
        return "pages/cluster-config";
    }

    @GetMapping("/page/connect")
    public String connectPage() {
        return "pages/connect";
    }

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
}
