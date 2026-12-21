package cn.com.cintel.kafkamonitor.service.admin;

import cn.com.cintel.kafkamonitor.dto.ConsumerGroupInfo;
import cn.com.cintel.kafkamonitor.event.ClusterConfigChangedEvent;
import cn.com.cintel.kafkamonitor.service.KafkaAdminService;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * 消费者组读取模块：收敛列表缓存 / 失败熔断 / 三轮批量读取。
 * <p>
 * 所有 Admin Future 的等待统一经 {@link AdminCall} seam（仅机械部分）；
 * 降级策略（空列表 / 熔断快照 / 直抛）留在本模块的各调用点。
 */
@Service
public class ConsumerGroupModule {

    private static final Logger log = LoggerFactory.getLogger(ConsumerGroupModule.class);

    /** 消费者组列表查询超时（毫秒）：无消费者 / Broker 不可达时快速失败 */
    private static final int GROUP_LIST_TIMEOUT_MS = 2000;
    /** 详情 / 位点三轮读取的单次等待超时（毫秒） */
    private static final long DETAIL_TIMEOUT_MS = 5000L;
    /** committed offset 汇总的单次等待超时（毫秒） */
    private static final long COMMITTED_TIMEOUT_MS = 10_000L;
    /** 成功结果缓存（毫秒） */
    private static final long GROUP_LIST_CACHE_MS = 10_000L;
    /** 失败后的熔断窗口（毫秒）：窗口内直接抛错，调用方立即降级为空 */
    private static final long GROUP_LIST_COOLDOWN_MS = 60_000L;

    /** 消费者组列表快照（成功结果或失败熔断标记；error 非空表示熔断中） */
    private final Map<String, GroupListSnapshot> groupListSnapshots = new ConcurrentHashMap<>();

    private record GroupListSnapshot(List<ConsumerGroupInfo> groups, long expireAt, String error) {}

    /** 三轮读取的结果：groups 为逐组降级后的列表，failure 记录首个机械失败（供「直抛」调用点使用） */
    private record FetchResult(List<ConsumerGroupInfo> groups, AdminCallException failure) {}

    private final KafkaAdminService adminService;
    private final AdminCall adminCall;

    public ConsumerGroupModule(KafkaAdminService adminService, AdminCall adminCall) {
        this.adminService = adminService;
        this.adminCall = adminCall;
    }

    // ==================== 缓存 / 事件 ====================

    /** 失效消费者组列表缓存（新建/删除消费者组、重置位点后由 facade 调用） */
    public void invalidateCache(String clusterName) {
        if (clusterName != null) {
            groupListSnapshots.remove(clusterName);
        }
    }

    /** 集群连接配置变更后清缓存；改名时旧名与新名一并清理。 */
    @EventListener
    public void onClusterConfigChanged(ClusterConfigChangedEvent event) {
        invalidateCache(event.getClusterName());
        String oldName = event.getOldClusterName();
        if (oldName != null && !oldName.equals(event.getClusterName())) {
            invalidateCache(oldName);
        }
    }

    // ==================== 列表（缓存 + 熔断）====================

    /**
     * 获取消费者组列表。成功缓存 10s，失败熔断 60s（熔断窗口内直接抛错）。
     */
    @SuppressWarnings("deprecation")
    public List<ConsumerGroupInfo> listConsumerGroups(String clusterName)
            throws ExecutionException, InterruptedException {
        long now = System.currentTimeMillis();
        GroupListSnapshot snapshot = groupListSnapshots.get(clusterName);
        if (snapshot != null && snapshot.expireAt() > now) {
            if (snapshot.error() != null) {
                throw new ExecutionException(snapshot.error(), null);
            }
            return new ArrayList<>(snapshot.groups());
        }

        Admin adminClient = adminService.getAdminClient(clusterName);
        Collection<ConsumerGroupListing> groups;
        try {
            groups = adminCall.await(
                    adminClient.listConsumerGroups(
                                    new ListConsumerGroupsOptions().timeoutMs(GROUP_LIST_TIMEOUT_MS)).all(),
                    GROUP_LIST_TIMEOUT_MS, "查询消费者组列表", clusterName);
        } catch (AdminCallException e) {
            Throwable cause = e.getCause();
            if (cause instanceof InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw ie;
            }
            if (cause instanceof TimeoutException) {
                throw markGroupListFailure(clusterName, "查询消费者组超时", cause, now);
            }
            throw markGroupListFailure(clusterName, rootMessage(cause), cause, now);
        }

        List<ConsumerGroupInfo> list = groups.stream()
                .map(group -> ConsumerGroupInfo.builder()
                        .groupId(group.groupId())
                        .state(group.state() != null ? group.state().toString() : "UNKNOWN")
                        .build())
                .collect(Collectors.toList());
        groupListSnapshots.put(clusterName, new GroupListSnapshot(list, now + GROUP_LIST_CACHE_MS, null));
        return list;
    }

    /** 记录一次查询失败并在熔断窗口内直接抛错，避免每次加载都等待超时。 */
    private ExecutionException markGroupListFailure(String clusterName, String message,
                                                    Throwable cause, long now) {
        groupListSnapshots.put(clusterName,
                new GroupListSnapshot(Collections.emptyList(), now + GROUP_LIST_COOLDOWN_MS, message));
        log.warn("查询消费者组失败({}), 接下来 {}s 内跳过该集群的消费者组查询: {}",
                message, GROUP_LIST_COOLDOWN_MS / 1000, message);
        return new ExecutionException(message, cause);
    }

    // ==================== 列表 + 成员数 ====================

    /** 通过一次批量 describeConsumerGroups 填充成员数，替代前端逐组请求详情（N+1）。 */
    public List<ConsumerGroupInfo> listConsumerGroupsWithMemberCount(String clusterName)
            throws ExecutionException, InterruptedException {
        List<ConsumerGroupInfo> groups;
        try {
            groups = listConsumerGroups(clusterName);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new ArrayList<>();
        } catch (Exception e) {
            log.debug("查询消费者组失败，按空列表返回: {}", e.getMessage());
            return new ArrayList<>();
        }
        if (groups.isEmpty()) {
            return groups;
        }
        List<String> groupIds = groups.stream()
                .map(ConsumerGroupInfo::getGroupId)
                .collect(Collectors.toList());

        Map<String, Integer> memberCounts = new HashMap<>();
        try {
            Map<String, KafkaFuture<ConsumerGroupDescription>> futures =
                    adminService.getAdminClient(clusterName).describeConsumerGroups(groupIds).describedGroups();
            for (Map.Entry<String, KafkaFuture<ConsumerGroupDescription>> e : futures.entrySet()) {
                try {
                    ConsumerGroupDescription desc = adminCall.await(
                            e.getValue(), DETAIL_TIMEOUT_MS, "查询消费者组成员数", clusterName);
                    memberCounts.put(e.getKey(), desc.members() != null ? desc.members().size() : 0);
                } catch (AdminCallException ignored) {
                    // 单个组失败不影响其它组
                }
            }
        } catch (Exception e) {
            log.debug("批量查询消费者组成员数失败: {}", e.getMessage());
        }

        for (ConsumerGroupInfo g : groups) {
            g.setMemberCount(memberCounts.getOrDefault(g.getGroupId(), 0));
        }
        return groups;
    }

    // ==================== 三轮批量读取（详情 / Lag 共用）====================

    /**
     * 获取消费者组详情：含 members assignments，lag 统一为 {@code Math.max(0, ...)}。
     * 任一轮失败即直抛（保留原 cause）。
     */
    public ConsumerGroupInfo getConsumerGroupDetail(String clusterName, String groupId)
            throws ExecutionException, InterruptedException {
        FetchResult result = fetchGroups(clusterName,
                Collections.singletonList(groupId), true, Collections.emptyMap());
        AdminCallException failure = result.failure();
        if (failure != null) {
            Throwable cause = failure.getCause();
            if (cause instanceof InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw ie;
            }
            throw new ExecutionException(failure.getMessage(), cause);
        }
        return result.groups().get(0);
    }

    /**
     * 批量获取消费者组 Lag 明细：三轮请求合并读取，members 不含 assignments，
     * lag 统一为 {@code Math.max(0, ...)}。失败降级为空列表。
     */
    public List<ConsumerGroupInfo> listConsumerGroupsWithOffsets(String clusterName) {
        List<ConsumerGroupInfo> result = new ArrayList<>();
        try {
            List<ConsumerGroupInfo> groups = listConsumerGroups(clusterName);
            if (groups.isEmpty()) {
                return result;
            }
            Map<String, String> fallbackStates = new LinkedHashMap<>();
            for (ConsumerGroupInfo g : groups) {
                fallbackStates.put(g.getGroupId(), g.getState());
            }
            return fetchGroups(clusterName, new ArrayList<>(fallbackStates.keySet()), false, fallbackStates).groups();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.debug("批量获取消费者组 Lag 明细被中断");
        } catch (Exception e) {
            // 失败已由 listConsumerGroups 记录一次 WARN 并熔断 60s，这里只降级返回空，避免刷新即刷屏
            log.debug("批量获取消费者组 Lag 明细失败: {}", e.getMessage());
        }
        return result;
    }

    /**
     * 三轮批量读取：① describeConsumerGroups → ② listConsumerGroupOffsets → ③ listOffsets(latest)。
     * 单组失败逐组降级（描述缺失沿用 fallbackState、位点失败则该组 offsets 为空），
     * 首个机械失败记入 {@link FetchResult#failure()} 供「直抛」调用点使用。
     */
    private FetchResult fetchGroups(String cluster, List<String> groupIds,
                                    boolean includeAssignments, Map<String, String> fallbackStates) {
        Admin adminClient = adminService.getAdminClient(cluster);
        AdminCallException[] firstFailure = new AdminCallException[1];

        // 1. 批量查询组描述（状态 / 成员）
        Map<String, ConsumerGroupDescription> descriptions = new HashMap<>();
        try {
            Map<String, KafkaFuture<ConsumerGroupDescription>> futures =
                    adminClient.describeConsumerGroups(groupIds).describedGroups();
            for (String groupId : groupIds) {
                KafkaFuture<ConsumerGroupDescription> future = futures.get(groupId);
                if (future == null) {
                    continue;
                }
                try {
                    descriptions.put(groupId, adminCall.await(
                            future, DETAIL_TIMEOUT_MS, "查询消费者组详情", cluster));
                } catch (AdminCallException e) {
                    recordFailure(firstFailure, e);
                    log.debug("查询消费者组 {} 描述失败: {}", groupId, e.getMessage());
                }
            }
        } catch (Exception e) {
            log.debug("批量查询消费者组描述失败: {}", e.getMessage());
        }

        // 2. 批量查询各组的提交位点
        Map<String, Map<TopicPartition, OffsetAndMetadata>> groupOffsets = new HashMap<>();
        try {
            Map<String, ListConsumerGroupOffsetsSpec> offsetSpecs = new LinkedHashMap<>();
            for (String groupId : groupIds) {
                offsetSpecs.put(groupId, new ListConsumerGroupOffsetsSpec());
            }
            ListConsumerGroupOffsetsResult batchResult = adminClient.listConsumerGroupOffsets(offsetSpecs);
            for (String groupId : groupIds) {
                try {
                    Map<TopicPartition, OffsetAndMetadata> offsets = adminCall.await(
                            batchResult.partitionsToOffsetAndMetadata(groupId),
                            DETAIL_TIMEOUT_MS, "查询消费者组位点", cluster);
                    if (offsets != null) {
                        groupOffsets.put(groupId, offsets);
                    }
                } catch (AdminCallException e) {
                    recordFailure(firstFailure, e);
                    log.debug("查询消费者组 {} 位点失败: {}", groupId, e.getMessage());
                }
            }
        } catch (Exception e) {
            log.debug("批量查询消费者组位点失败: {}", e.getMessage());
        }

        // 3. 批量查询所有涉及分区的最新位点
        Set<TopicPartition> allPartitions = new HashSet<>();
        for (Map<TopicPartition, OffsetAndMetadata> offsets : groupOffsets.values()) {
            allPartitions.addAll(offsets.keySet());
        }
        Map<TopicPartition, Long> endOffsets = new HashMap<>();
        if (!allPartitions.isEmpty()) {
            try {
                Map<TopicPartition, OffsetSpec> specs = allPartitions.stream()
                        .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
                Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> info = adminCall.await(
                        adminClient.listOffsets(specs).all(), DETAIL_TIMEOUT_MS, "查询分区最新位点", cluster);
                for (Map.Entry<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> e : info.entrySet()) {
                    endOffsets.put(e.getKey(), e.getValue().offset());
                }
            } catch (AdminCallException e) {
                recordFailure(firstFailure, e);
                log.debug("批量查询分区最新位点失败: {}", e.getMessage());
            } catch (Exception e) {
                log.debug("批量查询分区最新位点失败: {}", e.getMessage());
            }
        }

        // 4. 组装结果
        List<ConsumerGroupInfo> result = new ArrayList<>();
        for (String groupId : groupIds) {
            ConsumerGroupDescription desc = descriptions.get(groupId);

            List<ConsumerGroupInfo.MemberInfo> members = new ArrayList<>();
            if (desc != null && desc.members() != null) {
                for (MemberDescription m : desc.members()) {
                    ConsumerGroupInfo.MemberInfo.MemberInfoBuilder builder = ConsumerGroupInfo.MemberInfo.builder()
                            .memberId(m.consumerId())
                            .clientId(m.clientId())
                            .host(m.host());
                    if (includeAssignments && m.assignment() != null) {
                        builder.assignments(m.assignment().topicPartitions().stream()
                                .map(tp -> tp.topic() + "-" + tp.partition())
                                .collect(Collectors.toList()));
                    }
                    members.add(builder.build());
                }
            }

            List<ConsumerGroupInfo.TopicOffsetInfo> offsetInfos = new ArrayList<>();
            Map<TopicPartition, OffsetAndMetadata> offsets = groupOffsets.get(groupId);
            if (offsets != null) {
                for (Map.Entry<TopicPartition, OffsetAndMetadata> e : offsets.entrySet()) {
                    TopicPartition tp = e.getKey();
                    long current = e.getValue().offset();
                    long end = endOffsets.getOrDefault(tp, current);
                    offsetInfos.add(ConsumerGroupInfo.TopicOffsetInfo.builder()
                            .topic(tp.topic())
                            .partition(tp.partition())
                            .currentOffset(current)
                            .logEndOffset(end)
                            .lag(Math.max(0L, end - current))
                            .build());
                }
            }

            String state = desc != null
                    ? desc.state().toString()
                    : fallbackStates.getOrDefault(groupId, "UNKNOWN");
            String protocol = desc != null && desc.partitionAssignor() != null ? desc.partitionAssignor() : "";
            result.add(ConsumerGroupInfo.builder()
                    .groupId(groupId)
                    .state(state)
                    .protocol(protocol)
                    .members(members)
                    .offsets(offsetInfos)
                    .build());
        }
        return new FetchResult(result, firstFailure[0]);
    }

    private static void recordFailure(AdminCallException[] holder, AdminCallException failure) {
        if (holder[0] == null) {
            holder[0] = failure;
        }
    }

    private String rootMessage(Throwable t) {
        Throwable c = t;
        while (c.getCause() != null) {
            c = c.getCause();
        }
        return c.getMessage() != null ? c.getMessage() : String.valueOf(t.getMessage());
    }

    // ==================== committed offset 汇总 ====================

    /** 获取每个消费者组的 committed offset 总和（用于计算消费消息速率）。 */
    public Map<String, Long> getGroupCommittedOffsets(String clusterName) {
        Map<String, Long> result = new HashMap<>();
        try {
            List<ConsumerGroupInfo> groups = listConsumerGroups(clusterName);
            if (groups.isEmpty()) {
                return result;
            }
            Admin adminClient = adminService.getAdminClient(clusterName);
            Map<String, ListConsumerGroupOffsetsSpec> offsetSpecs = new LinkedHashMap<>();
            for (ConsumerGroupInfo g : groups) {
                offsetSpecs.put(g.getGroupId(), new ListConsumerGroupOffsetsSpec());
            }
            ListConsumerGroupOffsetsResult batchResult = adminClient.listConsumerGroupOffsets(offsetSpecs);
            for (ConsumerGroupInfo g : groups) {
                String groupId = g.getGroupId();
                try {
                    Map<TopicPartition, OffsetAndMetadata> offsets = adminCall.await(
                            batchResult.partitionsToOffsetAndMetadata(groupId),
                            COMMITTED_TIMEOUT_MS, "查询消费者组已提交位点", clusterName);
                    if (offsets == null) {
                        continue;
                    }
                    long total = offsets.values().stream()
                            .mapToLong(OffsetAndMetadata::offset).sum();
                    result.put(groupId, total);
                } catch (Exception e) {
                    log.debug("获取消费者组 {} committed offset 失败: {}", groupId, e.getMessage());
                }
            }
        } catch (Exception e) {
            log.debug("获取消费者组 offsets 失败: {}", e.getMessage());
        }
        return result;
    }
}
