# ADR 0073：测试基建 ESM loader 契约 seam

- 状态：已接受
- 日期：2026-12-24

## 上下文

项目无 `package.json`，9 份 `src/test/javascript/*.test.js` 各自用 `data:text/javascript;base64,...`
动态 `import` 加载 `shared/*.js` ESM；`toDataUrl`、相对 import 重写、唯一 nonce 与
`page-registry.test.js` 中 3 处重复的 `sharedUrls` 映射散落在各测试文件中，
构成测试基建的重复实现与漂移风险。

## 决定

1. 新增 CommonJS `src/test/javascript/helpers/esm-loader.js`，导出 `toDataUrl`、
   `loadWithNonce`、`loadSharedModule`、`buildSharedUrls`、`rewriteSharedImports`：
   - `toDataUrl` 统一生成 base64 data: URL；
   - `loadWithNonce` 追加递增 `// nonce=N`，保证每次拿到全新模块实例；
   - `loadSharedModule` 读取文件并支持 `transform`（相对 import 重写）与 `nonce` 选项；
   - `buildSharedUrls` 生成 `/js/shared/<name>` 所需的 7 项 data: URL 映射，
     同步重写 `http-request.js` / `dom-utils.js` 中的 `'./feedback.js'`；
   - `rewriteSharedImports` 把页面内联 module 的共享 import 重写为映射 URL。
2. 9 份 `*.test.js` 改为 `require('./helpers/esm-loader')` 复用上述 seam；
   `page-registry.test.js` 3 处复制收口（两处页面契约用 `buildSharedUrls` +
   `rewriteSharedImports`，compat 契约用 `toDataUrl` + `loadWithNonce`）。
3. 各测试文件的 DOM stub 语义各异（元素构造、事件分派、虚拟时钟），
   继续留在各自测试文件内，不放入 helper，避免行为漂移。

## 边界

- 纯搬迁、零行为变化：所有测试断言与加载语义等价，不回退既有契约断言。
- **不改** GLOSSARY.md、ADR 0001-0072、前十一轮 69 个候选、第十二轮组 A/B 改动、
  docs/agents、CLAUDE.md 与两份 docx；不写真实密码。
