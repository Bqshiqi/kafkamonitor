# ADR 0080：消费组无活跃成员同文件 guard

- 状态：已接受
- 日期：2026-12-24

## 上下文

`ClusterOpsModule` 中重置消费组位点与删除消费者组各有一段重复的
`ConsumerGroupDescription.members()` 活跃成员校验，仅错误文案尾段（「重置位点」/「删除」）不同。

## 决定

1. 在 `ClusterOpsModule` 内抽私有 `requireNoActiveMembers(ConsumerGroupDescription desc,
   String action)`：保留 `desc.members() != null ? desc.members().size() : 0` 与
   `memberCount > 0` 判定，仅参数化错误文案尾段，两处调用点行为逐字不变。
2. 新增 `ClusterOpsModuleGuardTest`：通过 `deleteConsumerGroup` 与
   `resetConsumerGroupOffsets` 非 preview 路径断言两处异常文案、零写网关交互，
   以及 `members()` 为 null / 空集合时正常放行。

## 边界

- 不触碰 ADR-0013 跨 module 端口化锁定；`ConsumerGroupModule` 与
  `ClusterOpsModule` 公共 API 签名不变。
- **不改** GLOSSARY.md、ADR 0001-0075 与 0078-0079、docs/agents、CLAUDE.md 与两份 docx；
  不写真实密码。
