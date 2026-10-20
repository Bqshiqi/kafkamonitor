package cn.com.cintel.kafkamonitor.security;

/**
 * 权限编码常量。与 {@code V14__create_rbac_tables.sql} 中 sys_permission 的种子保持一致。
 */
public final class PermCodes {

    private PermCodes() {}

    public static final String CLUSTER_MANAGE = "cluster:manage";

    public static final String TOPIC_CREATE = "topic:create";
    public static final String TOPIC_DELETE = "topic:delete";
    public static final String TOPIC_ALTER = "topic:alter";

    public static final String CONSUMER_GROUP_MANAGE = "consumergroup:manage";
    public static final String PARTITION_MANAGE = "partition:manage";

    public static final String MESSAGE_VIEW = "message:view";
    public static final String MESSAGE_PRODUCE = "message:produce";

    public static final String CONNECT_MANAGE = "connect:manage";

    public static final String ACL_VIEW = "acl:view";
    public static final String ACL_MANAGE = "acl:manage";

    public static final String ALERT_MANAGE = "alert:manage";
    public static final String ALERT_HANDLE = "alert:handle";

    public static final String INSPECTION_VIEW = "inspection:view";
    public static final String INSPECTION_RUN = "inspection:run";
    public static final String INSPECTION_EXPORT = "inspection:export";
    public static final String INSPECTION_CONFIG = "inspection:config";

    public static final String CONSUMPTION_VIEW = "consumption:view";
    public static final String CONSUMPTION_CONFIG = "consumption:config";

    public static final String USER_MANAGE = "user:manage";
    public static final String ROLE_MANAGE = "role:manage";
    public static final String AUDIT_VIEW = "audit:view";
}
