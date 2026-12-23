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

// showToast 已收敛为 feedback.js 的 re-export，安全渲染与降级行为见 feedback.test.js。
