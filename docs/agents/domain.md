# 领域文档

工程类技能在探索代码库时应如何消费本仓库的领域文档。

## 探索前先读这些

- 仓库根目录的 **`GLOSSARY.md`**，或
- 仓库根目录的 **`GLOSSARY-MAP.md`**（如果存在）：它指向每个上下文各自的 `GLOSSARY.md`，读取与当前主题相关的即可。
- **`docs/adr/`**：阅读与你即将改动的领域相关的 ADR。多上下文仓库还要检查 `src/<context>/docs/adr/` 中的上下文级决策。

如果这些文件不存在，**保持静默继续**。不要指出其缺失，也不要主动建议先创建它们。`/domain-modeling` 技能（通过 `/grill-with-docs` 和 `/improve-codebase-architecture` 触达）会在术语或决策真正确定时按需创建。

## 文件结构

单上下文仓库（大多数仓库）：

```
/
├── GLOSSARY.md
├── docs/adr/
│   ├── 0001-event-sourced-orders.md
│   └── 0002-postgres-for-write-model.md
└── src/
```

多上下文仓库（根目录存在 `GLOSSARY-MAP.md`）：

```
/
├── GLOSSARY-MAP.md
├── docs/adr/                          ← 系统级决策
└── src/
    ├── ordering/
    │   ├── GLOSSARY.md
    │   └── docs/adr/                  ← 上下文级决策
    └── billing/
        ├── GLOSSARY.md
        └── docs/adr/
```

## 使用术语表中的词汇

当你的输出命名领域概念（issue 标题、重构提案、假设、测试名称）时，使用 `GLOSSARY.md` 中定义的术语。不要使用术语表明确回避的同义词。

如果你需要的概念尚未收录在术语表中，这是一个信号：要么你在发明项目并未使用的语言（重新考虑），要么这里存在真实的缺口（记下来供 `/domain-modeling` 处理）。

## 标记 ADR 冲突

如果你的输出与现有 ADR 冲突，要明确指出，不要悄悄覆盖：

> _与 ADR-0007（event-sourced orders）矛盾，但值得重新讨论，因为……_
