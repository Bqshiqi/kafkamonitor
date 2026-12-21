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
            @RequestParam(required = false) String permissionType) throws Exception {
        return ApiResult.ok(aclService.describeAcls(clusterName, principal, host,
                resourceType, resourceName, patternType, operation, permissionType));
    }

    /**
     * 新增 ACL
     * <p>请求体：{ resourceType, resourceName, patternType, principal, host, operation, permissionType }
     */
    @RequirePermission(PermCodes.ACL_MANAGE)
    @Audit(action = "ACL_CREATE", resourceType = "ACL")
    @PostMapping("/{clusterName}/acls")
    public ApiResult createAcl(@PathVariable String clusterName,
                               @RequestBody Map<String, Object> body) throws Exception {
        aclService.createAcl(clusterName, body);
        return ApiResult.ok();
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
            @RequestParam(required = false) String permissionType) throws Exception {
        int deleted = aclService.deleteAcls(clusterName, principal, host,
                resourceType, resourceName, patternType, operation, permissionType);
        return ApiResult.ok(deleted);
    }
}
