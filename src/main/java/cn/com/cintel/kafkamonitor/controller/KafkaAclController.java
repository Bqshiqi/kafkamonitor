package cn.com.cintel.kafkamonitor.controller;

import cn.com.cintel.kafkamonitor.common.ApiResult;
import cn.com.cintel.kafkamonitor.security.Audit;
import cn.com.cintel.kafkamonitor.security.PermCodes;
import cn.com.cintel.kafkamonitor.security.RequirePermission;
import cn.com.cintel.kafkamonitor.service.KafkaAclService;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * Kafka ACL 管理接口。
 * <p>查询：{@code GET /api/kafka/{clusterName}/acls}（所有参数可选，为空即 ANY）；
 * 新增：{@code POST /api/kafka/{clusterName}/acls}；删除：{@code DELETE /api/kafka/{clusterName}/acls}（按同一组过滤条件删除）。
 */
@RestController
@RequestMapping("/api/kafka")
@CrossOrigin(origins = "*")
public class KafkaAclController {

    private final KafkaAclService aclService;

    public KafkaAclController(KafkaAclService aclService) {
        this.aclService = aclService;
    }

    /**
     * 查询 ACL 列表
     */
    @RequirePermission(PermCodes.ACL_VIEW)
    @GetMapping("/{clusterName}/acls")
    public ApiResult describeAcls(
            @PathVariable String clusterName,
            @RequestParam(required = false) String principal,
            @RequestParam(required = false) String host,
            @RequestParam(required = false) String resourceType,
            @RequestParam(required = false) String resourceName,
            @RequestParam(required = false) String patternType,
            @RequestParam(required = false) String operation,
            @RequestParam(required = false) String permissionType) {
        try {
            return ApiResult.ok(aclService.describeAcls(clusterName, principal, host,
                    resourceType, resourceName, patternType, operation, permissionType));
        } catch (Exception e) {
            return ApiResult.fail(rootMessage(e));
        }
    }

    /**
     * 新增 ACL
     * <p>请求体：{ resourceType, resourceName, patternType, principal, host, operation, permissionType }
     */
    @RequirePermission(PermCodes.ACL_MANAGE)
    @Audit(action = "ACL_CREATE", resourceType = "ACL")
    @PostMapping("/{clusterName}/acls")
    public ApiResult createAcl(@PathVariable String clusterName,
                               @RequestBody Map<String, Object> body) {
        try {
            aclService.createAcl(clusterName, body);
            return ApiResult.ok();
        } catch (Exception e) {
            return ApiResult.fail(rootMessage(e));
        }
    }

    /**
     * 删除匹配条件的 ACL，返回删除条数
     */
    @RequirePermission(PermCodes.ACL_MANAGE)
    @Audit(action = "ACL_DELETE", resourceType = "ACL")
    @DeleteMapping("/{clusterName}/acls")
    public ApiResult deleteAcls(
            @PathVariable String clusterName,
            @RequestParam(required = false) String principal,
            @RequestParam(required = false) String host,
            @RequestParam(required = false) String resourceType,
            @RequestParam(required = false) String resourceName,
            @RequestParam(required = false) String patternType,
            @RequestParam(required = false) String operation,
            @RequestParam(required = false) String permissionType) {
        try {
            int deleted = aclService.deleteAcls(clusterName, principal, host,
                    resourceType, resourceName, patternType, operation, permissionType);
            return ApiResult.ok(deleted);
        } catch (Exception e) {
            return ApiResult.fail(rootMessage(e));
        }
    }

    /** 取最内层异常消息，避免把 ExecutionException 的包装信息直接抛给前端 */
    private String rootMessage(Throwable e) {
        Throwable cause = e;
        while (cause.getCause() != null && cause.getCause() != cause) {
            cause = cause.getCause();
        }
        String msg = cause.getMessage();
        return (msg == null || msg.isBlank()) ? cause.getClass().getSimpleName() : msg;
    }
}
