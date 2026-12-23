// node --test 单元测试：dom-utils.js（用 data: URL 加载 ESM，避免引入 package.json）
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const MODULE_PATH = path.join(
    __dirname, '../../main/resources/static/js/shared/dom-utils.js');
const FEEDBACK_PATH = path.join(
    __dirname, '../../main/resources/static/js/shared/feedback.js');

function toDataUrl(src) {
    return 'data:text/javascript;base64,' + Buffer.from(src).toString('base64');
}

function loadModule() {
    // data: URL 无法解析相对 import，把 re-export 目标替换为 feedback.js 的 data: URL
    const src = fs.readFileSync(MODULE_PATH, 'utf8')
        .replace("'./feedback.js'", JSON.stringify(toDataUrl(fs.readFileSync(FEEDBACK_PATH, 'utf8'))));
    return import(toDataUrl(src));
}

// 最小 DOM stub：仅模拟 createElement('div') 的 textContent -> innerHTML 转义语义。
function installDocumentStub() {
    globalThis.document = {
        createElement(tag) {
            return {
                tagName: String(tag).toUpperCase(),
                innerHTML: '',
                set textContent(v) {
                    this.innerHTML = String(v)
                        .replace(/&/g, '&amp;')
                        .replace(/</g, '&lt;')
                        .replace(/>/g, '&gt;')
                        .replace(/"/g, '&quot;')
                        .replace(/'/g, '&#39;');
                }
            };
        },
        getElementById() { return null; }
    };
}

test('escapeHtml 空值与特殊字符转义', async () => {
    installDocumentStub();
    const m = await loadModule();
    assert.equal(m.escapeHtml(''), '');
    assert.equal(m.escapeHtml(null), '');
    assert.equal(m.escapeHtml(undefined), '');
    assert.equal(m.escapeHtml('<script>alert("x")</script>'),
        '&lt;script&gt;alert(&quot;x&quot;)&lt;/script&gt;');
    assert.equal(m.escapeHtml("a & b 'c' <d>"), 'a &amp; b &#39;c&#39; &lt;d&gt;');
});

test('fmtTime 空值与 ISO 时间格式边界', async () => {
    const m = await loadModule();
    assert.equal(m.fmtTime(null), '-');
    assert.equal(m.fmtTime(undefined), '-');
    assert.equal(m.fmtTime(''), '-');
    assert.equal(m.fmtTime('2026-12-22T08:05:09'), '2026-12-22 08:05:09');
    assert.equal(m.fmtTime('2026-12-22T08:05:09.123Z'), '2026-12-22 08:05:09');
    assert.equal(m.fmtTime('2026-12-22'), '2026-12-22');
});

test('formatNumber 空值、千分位与小数', async () => {
    const m = await loadModule();
    assert.equal(m.formatNumber(undefined), '-');
    assert.equal(m.formatNumber(null), '-');
    assert.equal(m.formatNumber(0), '0');
    assert.equal(m.formatNumber(1234567), '1,234,567');
    // 与 app.js 原正则一致：仅按整数部分分组，小数位超过 3 位时不作特殊处理
    assert.equal(m.formatNumber(1234.5678), '1,234.5,678');
    assert.equal(m.formatNumber('987654321'), '987,654,321');
});

test('formatCompact 阈值、小数位与空值边界', async () => {
    const m = await loadModule();
    assert.equal(m.formatCompact(0), 0);
    assert.equal(m.formatCompact(null), 0);
    assert.equal(m.formatCompact(undefined), 0);
    assert.equal(m.formatCompact(''), 0);
    assert.equal(m.formatCompact(999), 999);
    assert.equal(m.formatCompact(999.9), 999.9);
    assert.equal(m.formatCompact(1000), '1.0K');
    assert.equal(m.formatCompact(1234), '1.2K');
    assert.equal(m.formatCompact(999999), '1000.0K');
    assert.equal(m.formatCompact(1000000), '1.0M');
    assert.equal(m.formatCompact(12345678), '12.3M');
    assert.equal(m.formatCompact('2500'), '2.5K');
    assert.equal(m.formatCompact('500'), '500');
    assert.equal(m.formatCompact(-5), -5);
});

test('契约：formatCompact 与 7 处紧凑格式化原逻辑完全等价', async () => {
    const m = await loadModule();
    const oldPlain = n => {
        n = n || 0;
        if (n >= 1000000) return (n / 1000000).toFixed(1) + 'M';
        if (n >= 1000) return (n / 1000).toFixed(1) + 'K';
        return n;
    };
    const oldRate = v => {
        v = Number(v || 0);
        if (v >= 1000000) return (v / 1000000).toFixed(1) + 'M 条/分';
        if (v >= 1000) return (v / 1000).toFixed(1) + 'K 条/分';
        return Math.round(v) + ' 条/分';
    };
    const samples = [0, 1, 999, 999.9, 1000, 1234, 999999, 1000000, 1234567, 12345678,
        null, undefined, '', '500', '2500', -5, NaN];
    for (const v of samples) {
        assert.equal(String(m.formatCompact(v)), String(oldPlain(v)), '紧凑数字等价: ' + String(v));
    }
    const rate = v => {
        const n = Number(v || 0);
        return (n < 1000 ? Math.round(n) : m.formatCompact(n)) + ' 条/分';
    };
    for (const v of samples) {
        assert.equal(rate(v), oldRate(v), '速率后缀等价: ' + String(v));
    }

    // app.js 3 处 + overview.html 3 处调用 + rebalance.html 1 处调用，均已收口
    const root = path.join(__dirname, '../../main/resources');
    const app = fs.readFileSync(path.join(root, 'static/js/app.js'), 'utf8');
    const overview = fs.readFileSync(path.join(root, 'templates/pages/overview.html'), 'utf8');
    const rebalance = fs.readFileSync(path.join(root, 'templates/pages/rebalance.html'), 'utf8');
    const combined = app + overview + rebalance;
    assert.ok(!/toFixed\(1\)\s*\+\s*'[KM]'/.test(combined), '不应残留手写的紧凑数字格式化');
    assert.match(app, /elLag\.textContent = formatCompact\(totalLag\)/);
    assert.equal((app.match(/formatCompact\(totalLag\)/g) || []).length, 2);
    assert.match(app, /callback: v => formatCompact\(v\)/);
    assert.match(overview, /window\.kafkamonitor\.formatCompact\(v\)\) \+ ' 条\/分'/);
    assert.match(overview, /return window\.kafkamonitor\.formatCompact\(n\)/);
    assert.match(rebalance, /return window\.kafkamonitor\.formatCompact\(n\)/);
});

test('escapeAttr 转义 & < > " \' 并支持空值', async () => {
    const m = await loadModule();
    assert.equal(m.escapeAttr(null), '');
    assert.equal(m.escapeAttr(undefined), '');
    assert.equal(m.escapeAttr(0), '0');
    assert.equal(m.escapeAttr(`a'b"c & <tag>`), 'a&#39;b&quot;c &amp; &lt;tag&gt;');
});

test('actionAttrs 构造 data-action + data-*，特殊字符不截断属性且键名转 kebab-case', async () => {
    const m = await loadModule();
    const raw = `c'name" \\ & <x>`;
    const out = m.actionAttrs('toggleConnectorDetail', { name: raw, taskId: 12, skipped: null });
    assert.ok(out.startsWith(' data-action="toggleConnectorDetail"'));
    assert.ok(out.includes(' data-name="c&#39;name&quot; \\ &amp; &lt;x&gt;"'));
    assert.ok(out.includes(' data-task-id="12"'));
    assert.ok(!out.includes('skipped'));
    assert.equal((out.match(/"/g) || []).length, 6, '属性值中的引号全部已转义，不产生额外属性边界');
});

// showToast 已收敛为 feedback.js 的 re-export，安全渲染与降级行为见 feedback.test.js。
