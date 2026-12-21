package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.common.ApiResult;
import cn.com.cintel.kafkamonitor.dto.ConsumptionStatConfigView;
import cn.com.cintel.kafkamonitor.security.PermCodes;
import cn.com.cintel.kafkamonitor.security.RequirePermission;
import cn.com.cintel.kafkamonitor.service.ConsumptionStatService;
import jakarta.servlet.http.HttpSession;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 消费量 / 生产量统计接口。
 */
@RestController
@RequestMapping("/api/consumption")
@CrossOrigin(origins = "*")
public class ConsumptionStatController {

    private final ConsumptionStatService statService;

    public ConsumptionStatController(ConsumptionStatService statService) {
        this.statService = statService;
    }

    /** 统计查询（消费量 / 生产量，小时 / 天） */
    @GetMapping("/stat")
    @RequirePermission(PermCodes.CONSUMPTION_VIEW)
    public ApiResult stat(@RequestParam("cluster") String cluster,
                          @RequestParam("topic") String topic,
                          @RequestParam(value = "type", defaultValue = ConsumptionStatService.TYPE_CONSUME) String type,
                          @RequestParam(value = "granularity", defaultValue = ConsumptionStatService.GRAN_HOUR) String granularity,
                          @RequestParam(value = "range", required = false) Integer range,
                          @RequestParam(value = "group", required = false) List<String> groups) {
        if (cluster == null || cluster.isBlank() || topic == null || topic.isBlank()) {
            return ApiResult.fail("缺少集群或 Topic 参数");
        }
        try {
            return ApiResult.ok(statService.query(cluster, topic, type, granularity, range, groups));
        } catch (Exception e) {
            return ApiResult.fail(e.getMessage());
        }
    }

    /** 生产量 vs 消费量对比（复用同一批时间桶，供双线图） */
    @GetMapping("/compare")
    @RequirePermission(PermCodes.CONSUMPTION_VIEW)
    public ApiResult compare(@RequestParam("cluster") String cluster,
                             @RequestParam("topic") String topic,
                             @RequestParam(value = "granularity", defaultValue = ConsumptionStatService.GRAN_HOUR) String granularity,
                             @RequestParam(value = "range", required = false) Integer range,
                             @RequestParam(value = "group", required = false) List<String> groups) {
        if (cluster == null || cluster.isBlank() || topic == null || topic.isBlank()) {
            return ApiResult.fail("缺少集群或 Topic 参数");
        }
        try {
            return ApiResult.ok(statService.compare(cluster, topic, granularity, range, groups));
        } catch (Exception e) {
            return ApiResult.fail(e.getMessage());
        }
    }

    /** 按分区拆解（实时位点快照；group 可选，指定后附带已提交位点与积压） */
    @GetMapping("/partitions")
    @RequirePermission(PermCodes.CONSUMPTION_VIEW)
    public ApiResult partitions(@RequestParam("cluster") String cluster,
                                @RequestParam("topic") String topic,
                                @RequestParam(value = "group", required = false) String group) {
        if (cluster == null || cluster.isBlank() || topic == null || topic.isBlank()) {
            return ApiResult.fail("缺少集群或 Topic 参数");
        }
        try {
            return ApiResult.ok(statService.partitionBreakdown(cluster, topic, group));
        } catch (Exception e) {
            return ApiResult.fail(e.getMessage());
        }
    }

    /** 消费量骤降检测（检测点=最近一个完整小时，与基线窗口均值比较） */
    @GetMapping("/drops")
    @RequirePermission(PermCodes.CONSUMPTION_VIEW)
    public ApiResult drops(@RequestParam("cluster") String cluster,
                           @RequestParam(value = "topic", required = false) String topic,
                           @RequestParam(value = "group", required = false) List<String> groups,
                           @RequestParam(value = "hours", required = false) Integer hours,
                           @RequestParam(value = "threshold", required = false) Double threshold,
                           @RequestParam(value = "minBaseline", required = false) Long minBaseline) {
        if (cluster == null || cluster.isBlank()) {
            return ApiResult.fail("缺少集群参数");
        }
        try {
            return ApiResult.ok(statService.declineReport(cluster, topic, groups, hours, threshold, minBaseline));
        } catch (Exception e) {
            return ApiResult.fail(e.getMessage());
        }
    }

    /** Topic 列表：candidates（全部候选，配置用）/ statTopics（已配置，查询用） */
    @GetMapping("/topics")
    @RequirePermission(PermCodes.CONSUMPTION_VIEW)
    public ApiResult topics(@RequestParam("cluster") String cluster) {
        try {
            Map<String, Object> data = new LinkedHashMap<>();
            data.put("candidates", statService.listCandidateTopics(cluster));
            data.put("statTopics", statService.listStatTopics(cluster));
            return ApiResult.ok(data);
        } catch (Exception e) {
            return ApiResult.fail(e.getMessage());
        }
    }

    /** 查询统计范围配置 */
    @GetMapping("/config")
    @RequirePermission(PermCodes.CONSUMPTION_VIEW)
    public ApiResult getConfig(@RequestParam("cluster") String cluster) {
        try {
            return ApiResult.ok(statService.getConfig(cluster));
        } catch (Exception e) {
            return ApiResult.fail(e.getMessage());
        }
    }

    /** 更新统计范围配置（全量覆盖） */
    @PutMapping("/config")
    @RequirePermission(PermCodes.CONSUMPTION_CONFIG)
    public ApiResult updateConfig(@RequestBody ConsumptionStatConfigView body, HttpSession session) {
        try {
            if (body == null || body.getClusterName() == null || body.getClusterName().isBlank()) {
                return ApiResult.fail("缺少集群参数");
            }
            return ApiResult.ok(statService.updateConfig(body.getClusterName(), body, currentUsername(session)));
        } catch (Exception e) {
            return ApiResult.fail(e.getMessage());
        }
    }

    private static String currentUsername(HttpSession session) {
        if (session == null) return null;
        Object obj = session.getAttribute("user");
        if (obj instanceof Map<?, ?> map) {
            Object nickname = map.get("nickname");
            if (nickname != null) return String.valueOf(nickname);
            Object username = map.get("username");
            if (username != null) return String.valueOf(username);
        }
        return null;
    }
}
