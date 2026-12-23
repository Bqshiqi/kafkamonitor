# ADR 0058：initPage 双轨分发收口到 pageRegistry

- 状态：已接受
- 日期：2026-12-23

## 上下文

ADR 0008 建立了 `shared/page-registry.js` seam 并保留 10 个 `initPage` 分支，9 个页面逐步由页面 module 顶层注册；但 `app.js` 仍以 `path.includes('/page/...')` 直接调用自身 10 个初始化入口，与 `runPageInit()` 形成双轨分发，且 `producers`/`producer`、`acl`/`alerts` 依赖分支顺序与 `endsWith` 特判规避误命中。

## 决定

1. `app.js` 新增 `registerAppPageInitializers()`，把 10 个初始化入口按精确 `pageKey` 注册进 `window.kafkamonitor.pageRegistry`：`cluster-config`/`topics`/`consumers`/`performance`/`messages`/`producers`/`producer`/`monitor`/`connect`/`overview`。`performance` 包装 `loadPerformanceMetrics()` + `perfAutoRefresh` 自动刷新，`producers` 包装 `loadProducers()` + `producerAutoRefresh` 自动刷新，`overview` 注册 `initClusterTabs`（二级页签懒加载）；`producer` 与 `messages` 共用 `loadTopicSelects`。
2. 注册在 `DOMContentLoaded` 处理器内、`initPage()` 之前执行，确保晚于 deferred 的 `compat.js` 挂载命名空间；页面 module 的 9 个注册在模块求值时先完成，键集合与 app.js 的 10 个键互不重叠，无覆盖冲突。
3. `initPage()` 收敛为门户分支（`loadPortalClusters()` + `initPortalViewFromUrl()`）+ 集群守卫（`requiresCluster` / `getStoredCluster` / `ensureClustersLoaded`）+ `runPageInit()`（按 `pathname` 最后一段精确键调用 `registry.runPageInitializer(pageKey)`）+ 告警轮询启动；原路径顺序陷阱因精确键分发而消除。
4. `page-registry.test.js` 更新 `initPage` 契约，并新增 10 个入口注册、页内副作用保留与双轨消除断言（仅最小增补，保留既有断言）。

## 为什么

所有页面入口统一经 `pageRegistry` 分发，是 ADR 0008 的收尾深化；精确键映射消除 `includes` 顺序依赖，路径 URL 与页面行为不变。

## 边界

- **不改**页面路由 URL、集群守卫、告警轮询、页面 DOM 契约与业务函数签名；门户与集群配置守卫语义完全不变。
- **不改** GLOSSARY.md、ADR 0001-0057、docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
