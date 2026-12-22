# ADR 0010：ApiResult 遗留字段收进显式 adapter

- 状态：已接受
- 日期：2026-12-21

## 上下文

ADR 0001 统一了 JSON 响应封套 `ApiResult`（success / data / error / message）。但历史上有约 33 个端点在顶层额外返回自定义键（`count` / `rules` / `events` / `total` / `message` 等），通过 `ApiResult.with(String, Object)` 把字段平铺到顶层。这些键名以字符串散落在多个 controller 中：既没有白名单约束，也没有冲突检测，任何 key 都能写入，甚至可能覆盖核心封套字段。

前端 JS 与模板强依赖其中 9 个顶层键（如 `events` / `count` / `version` / `url` / `actions` / `clusters` / `total` / `rules` / `channels` / `message`），顶层结构必须保持不变。因此不能把这些字段移入 `data`，也不能改动前端。

## 决定

1. 新建独立类 `common/ApiResultAdapter`，持有 `ApiResult`，提供静态入口（`of` / `ok` / `fail`）与具名链式方法（`withCount` / `withRules` / `withEvents` / `withMessage` 等），最终 `build()` 返回封套。
2. 白名单登记全部 16 个遗留键：`count` / `total` / `page` / `size` / `actions` / `clusters` / `rules` / `rule` / `message` / `channels` / `channel` / `events` / `url` / `version` / `commit` / `kafka_cluster_id`。具名方法与通用 `with` 均只允许写白名单键。
3. 冲突检测：通用 `with` 拒绝核心字段 `success` / `data` / `error` / `message`；`message` 作为遗留键只能用 `withMessage` 显式写入，且核心 `message` 非 null 时抛 `IllegalStateException`，避免序列化出重复的顶层 `message`。
4. `ApiResult.with()` 保留原行为不变，仅加 `@Deprecated` 与迁移 Javadoc，兼容尚未迁移的端点。
5. 渐进迁移：把 16 处直接 `.with(...)` 调用及 `AlertController` 两个字符串键辅助函数覆盖的 17 个端点，全部改为 adapter 具名方法；响应结构、字段名、HTTP 状态、权限/审计注解保持不变。

## 为什么

- 遗留键从「任意字符串」变成「16 个具名方法 + 白名单」，写错键名或覆盖核心字段会在编译期/运行期暴露，而非静默产出错误 JSON。
- `message` 既是核心字段又是遗留键，用单独方法和明确冲突策略消除重复键风险，同时保留前端强依赖的顶层 `message`。
- `@Deprecated` 而非删除 `with()`，让迁移可分批进行，未迁端点行为零变化。

## 前端契约不变

adapter 内部仍调用 `ApiResult.with()` 写入 `extra`，继续经 `@JsonAnyGetter` 平铺到顶层。9 个强依赖顶层键的位置与取值完全不变，前端 JS / 模板一行不改。

## 考虑过的方案

- **把遗留字段移入 `data`**：前端强依赖顶层键，须改前端，违反零改动约束，拒绝。
- **直接删除 `ApiResult.with()`**：未迁端点会编译失败，无法渐进迁移，拒绝；改为 `@Deprecated` 保留。
- **在 controller 内手工校验键名**：重复样板且易漏，拒绝；收进单一 adapter 统一校验。
