# Issue 跟踪器：本地 Markdown

本仓库的 issue 与 spec 以 Markdown 文件形式存放在 `.scratch/` 目录下。

## 约定

- 每个特性一个目录：`.scratch/<feature-slug>/`
- spec 文件为 `.scratch/<feature-slug>/spec.md`
- 实施类 issue 一个 ticket 一个文件：`.scratch/<feature-slug>/issues/<NN>-<slug>.md`，从 `01` 开始编号，不要合并成单个 tickets 文件
- Triage 状态记录在每个 issue 文件靠近顶部的 `Status:` 行（角色字符串见 `triage-labels.md`）
- 评论与对话历史追加到文件底部的 `## Comments` 标题下

## 当技能要求"发布到 issue 跟踪器"时

在 `.scratch/<feature-slug>/` 下创建新文件（必要时创建目录）。

## 当技能要求"获取相关 ticket"时

直接读取对应路径的文件。用户通常会直接给出路径或 issue 编号。

## Wayfinding 操作

供 `/wayfinder` 使用。**地图（map）** 是一个文件，每个 ticket 对应一个**子（child）** 文件。

- **地图**：`.scratch/<effort>/map.md`（包含 Notes / Decisions-so-far / Fog 正文）。
- **子 ticket**：`.scratch/<effort>/issues/NN-<slug>.md`，从 `01` 开始编号，正文中写问题。`Type:` 行记录 ticket 类型（`research`/`prototype`/`grilling`/`task`）；`Status:` 行记录 `claimed`/`resolved`。
- **阻塞**：靠近顶部写 `Blocked by: NN, NN`。当列出的文件全部为 `resolved` 时该 ticket 解除阻塞。
- **前沿（Frontier）**：扫描 `.scratch/<effort>/issues/` 中未关闭、未阻塞且未被认领的文件；编号最小的优先。
- **认领（Claim）**：开始工作前将 `Status:` 设为 `claimed` 并保存。
- **解决（Resolve）**：在 `## Answer` 标题下追加答案，将 `Status:` 设为 `resolved`，然后在 `map.md` 的 `## Decisions so far` 标题下添加一条上下文指针（摘要 + 链接）。
