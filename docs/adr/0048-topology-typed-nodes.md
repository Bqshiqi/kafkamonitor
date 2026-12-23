# ADR 0048：TopologyAssembler typed 中间态（TopicLink / TopicOverviewNode）

- 状态：已接受
- 日期：2026-12-23

## 上下文

`TopologyAssembler.toTopology` 与 `toTopicsOverview`（原 142-159、248-269 行）直接在可写 `Map<String, Object>`
中拼装 Topic 明细、连线与消费者条目，概览侧依赖 `(List<Map<String, Object>>)` 裸强转和
`((Number) owner.get("totalLag")).longValue()` / `((Number) t.get("consumerGroupCount")).intValue()` 下转，
键序与字段类型靠约定维系，重构时容易破坏前端契约。

## 决定

1. 在 `TopologyAssembler` 内引入 typed record 中间态：
   - `TopicLink(topic, partitions, totalOffset, committedOffset, lag)`，提供 `toDetailMap()`（组内 Topic 明细）
     与 `toLinkMap(groupId)`（拓扑连线）；
   - `TopicConsumer(groupId, state, memberCount, link)` 与 `TopicOverviewNode(name, internal, partitionCount,
     replicationFactor, totalMessages, partitions, consumers)`，提供 `totalLag()`、`subscribed()` 与 `toDetailMap()`；
   - 私有 `toTopicLink(GroupAggregate, TopicAggregate)` 统一把聚合结果转为 typed 连线。
2. 两个视图均基于 typed 中间态生成输出 Map，消除裸强转与 `Number` 下转；消费者数量与 per-topic
   `totalLag` 由 `consumers` 派生，输出 Map 键名、顺序与值类型逐项保持不变。
3. **保留双 `totalLag` 口径（ADR 0038）**：拓扑 `stats.totalLag` / `groups[].lag` 仍按 group 的
   `ConsumerGroupSummary.totalLag` 累加（含未匹配 Topic 的连线），概览 `stats.totalLag` /
   `topics[].totalLag` 仍按匹配 link 的 `lag` 累加；两者不合并。
4. 扩充 `TopologyAssemblerTest`：typed 中间态与输出 Map 等价、双 lag 口径分歧场景与全部输出 Map 键序；
   既有断言全部保持通过。

## 为什么

typed 中间态把变化收敛到 record 构造与 `to*Map()` 方法，编译期保证字段类型，
消除运行时强转脆弱点，同时输出层仍严格维持既有 HTTP Map 契约。

## 边界

- **不改** HTTP/DB 契约、Controller 签名、DB schema/entity、文案语义与输出 Map 键序/值类型（仅搬不改）。
- **不改** GLOSSARY.md、ADR 0001-0045、前八轮 48 个候选、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
