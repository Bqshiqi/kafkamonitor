// node --test 单元测试：table-utils.js（data: URL 加载 ESM + document stub，无 npm 依赖）
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { loadSharedModule } = require('./helpers/esm-loader');

const MODULE_PATH = path.join(
    __dirname, '../../main/resources/static/js/shared/table-utils.js');

function loadModule() {
    return loadSharedModule(MODULE_PATH);
}

function makeEl(tag) {
    return {
        tagName: String(tag).toUpperCase(),
        className: '',
        children: [],
        attributes: {},
        _text: '',
        setAttribute(k, v) { this.attributes[k] = String(v); },
        getAttribute(k) { return this.attributes[k]; },
        appendChild(c) { this.children.push(c); c.parentNode = this; return c; },
        get textContent() { return this._text; },
        set textContent(v) { this._text = String(v); this.children = []; }
    };
}
function textOf(el) {
    return el._text + el.children.map(textOf).join('');
}
function setup() {
    const originalDoc = globalThis.document;
    globalThis.document = { createElement(tag) { return makeEl(tag); } };
    return { restore() { globalThis.document = originalDoc; } };
}

// ---------------- paginate ----------------

test('paginate 正常切片与元数据（start/end 为 0 基切片下标）', async () => {
    const m = await loadModule();
    const rows = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
    const r = m.paginate(rows, 2, 3);
    assert.deepEqual(r.rows, [4, 5, 6]);
    assert.equal(r.page, 2);
    assert.equal(r.size, 3);
    assert.equal(r.total, 10);
    assert.equal(r.totalPages, 4);
    assert.equal(r.start, 3);
    assert.equal(r.end, 6);
});

test('paginate page 越界：小于 1 归 1，大于 totalPages 归末页', async () => {
    const m = await loadModule();
    const rows = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
    const low = m.paginate(rows, 0, 3);
    assert.equal(low.page, 1);
    assert.deepEqual(low.rows, [1, 2, 3]);
    assert.equal(m.paginate(rows, -5, 3).page, 1);
    const high = m.paginate(rows, 99, 3);
    assert.equal(high.page, 4);
    assert.deepEqual(high.rows, [10]);
});

test('paginate 空数组：totalPages=0、page=1、start=end=0、rows=[]', async () => {
    const m = await loadModule();
    const r = m.paginate([], 1, 5);
    assert.deepEqual(r.rows, []);
    assert.equal(r.total, 0);
    assert.equal(r.totalPages, 0);
    assert.equal(r.page, 1);
    assert.equal(r.start, 0);
    assert.equal(r.end, 0);
});

test('paginate size 非正整数退化为全部行', async () => {
    const m = await loadModule();
    const r = m.paginate([1, 2, 3], 1, 0);
    assert.equal(r.size, 3);
    assert.deepEqual(r.rows, [1, 2, 3]);
    assert.equal(r.totalPages, 1);
});

test('paginate 不修改原数组且返回新数组', async () => {
    const m = await loadModule();
    const rows = [1, 2, 3, 4, 5];
    const snapshot = rows.slice();
    const r = m.paginate(rows, 2, 2);
    assert.deepEqual(rows, snapshot);
    assert.notEqual(r.rows, rows);
});

// ---------------- sortRows ----------------

test('sortRows asc / desc', async () => {
    const m = await loadModule();
    const rows = [{ n: 3 }, { n: 1 }, { n: 2 }];
    assert.deepEqual(m.sortRows(rows, 'n', 'asc').map(x => x.n), [1, 2, 3]);
    assert.deepEqual(m.sortRows(rows, 'n', 'desc').map(x => x.n), [3, 2, 1]);
});

test('sortRows 稳定性：相同 key 保原序（asc/desc 均保序）', async () => {
    const m = await loadModule();
    const rows = [
        { k: 'a', id: 1 }, { k: 'b', id: 2 },
        { k: 'a', id: 3 }, { k: 'b', id: 4 }, { k: 'a', id: 5 }
    ];
    assert.deepEqual(m.sortRows(rows, 'k', 'asc').map(x => x.id), [1, 3, 5, 2, 4]);
    assert.deepEqual(m.sortRows(rows, 'k', 'desc').map(x => x.id), [2, 4, 1, 3, 5]);
});

test('sortRows 缺失值恒排末尾、保持原相对序，不受方向影响', async () => {
    const m = await loadModule();
    const rows = [
        { id: 'two', n: 2 }, { id: 'undef', n: undefined },
        { id: 'one', n: 1 }, { id: 'null', n: null }, { id: 'three', n: 3 }
    ];
    assert.deepEqual(m.sortRows(rows, 'n', 'asc').map(x => x.id),
        ['one', 'two', 'three', 'undef', 'null']);
    assert.deepEqual(m.sortRows(rows, 'n', 'desc').map(x => x.id),
        ['three', 'two', 'one', 'undef', 'null']);
});

test('sortRows 支持嵌套 key、数字字符串按数值，且不修改原数组', async () => {
    const m = await loadModule();
    const rows = [
        { meta: { n: '10' }, id: 'b' },
        { meta: { n: 2 }, id: 'a' }
    ];
    const snapshot = JSON.stringify(rows);
    const sorted = m.sortRows(rows, 'meta.n', 'asc');
    assert.deepEqual(sorted.map(x => x.id), ['a', 'b']);
    assert.equal(JSON.stringify(rows), snapshot);
    assert.notEqual(sorted, rows);
});

// ---------------- renderState ----------------

test('renderState empty 默认文案与自定义 message', async () => {
    const ctx = setup();
    try {
        const m = await loadModule();
        const container = makeEl('div');
        m.renderState(container, 'empty', 0);
        assert.equal(textOf(container), '暂无数据');
        assert.equal(container.children.length, 1);
        assert.match(container.children[0].className, /table-state-empty/);

        const custom = makeEl('div');
        m.renderState(custom, 'empty', 0, { message: '暂无巡检报告' });
        assert.equal(textOf(custom), '暂无巡检报告');
    } finally { ctx.restore(); }
});

test('renderState count 显示“共 N 条”', async () => {
    const ctx = setup();
    try {
        const m = await loadModule();
        const container = makeEl('div');
        m.renderState(container, 'count', 7);
        assert.equal(textOf(container), '共 7 条');
        assert.match(container.children[0].className, /table-state-count/);
    } finally { ctx.restore(); }
});

test('renderState kind=none 不渲染、不改动容器', async () => {
    const ctx = setup();
    try {
        const m = await loadModule();
        const container = makeEl('div');
        container.appendChild(makeEl('span'));
        const before = container.children.length;
        const ret = m.renderState(container, 'none', 5);
        assert.equal(ret, container);
        assert.equal(container.children.length, before);
        assert.equal(textOf(container), '');
    } finally { ctx.restore(); }
});

test('renderState 容器缺失时优雅返回', async () => {
    const ctx = setup();
    try {
        const m = await loadModule();
        assert.equal(m.renderState(null, 'count', 3), null);
    } finally { ctx.restore(); }
});

// ---------------- renderTableState ----------------

test('renderTableState 渲染保留原 DOM 结构、colspan 与 class', async () => {
    const ctx = setup();
    try {
        const m = await loadModule();
        const tbody = makeEl('tbody');
        tbody.appendChild(makeEl('tr'));
        const ret = m.renderTableState(tbody, 8, 'empty', '暂无记录');
        assert.equal(ret, tbody);
        assert.equal(tbody.children.length, 1);
        const tr = tbody.children[0];
        assert.equal(tr.tagName, 'TR');
        assert.equal(tr.children.length, 1);
        const td = tr.children[0];
        assert.equal(td.tagName, 'TD');
        assert.equal(td.getAttribute('colspan'), '8');
        assert.equal(td.className, 'text-center text-muted py-3');
        assert.equal(textOf(td), '暂无记录');

        m.renderTableState(tbody, 6, 'error', '加载失败: boom');
        assert.equal(tbody.children.length, 1, '重渲染应清空旧行');
        assert.equal(tbody.children[0].children[0].getAttribute('colspan'), '6');
        assert.equal(tbody.children[0].children[0].className, 'text-danger');
        assert.equal(textOf(tbody), '加载失败: boom');

        m.renderTableState(tbody, 8, 'muted', '加载中…');
        assert.equal(tbody.children[0].children[0].className, 'text-muted');
        assert.equal(textOf(tbody), '加载中…');
    } finally { ctx.restore(); }
});

test('renderTableState textContent 注入，e.message 中的 HTML 不解析', async () => {
    const ctx = setup();
    try {
        const m = await loadModule();
        const tbody = makeEl('tbody');
        const payload = '<img src=x onerror="alert(1)"> 失败';
        m.renderTableState(tbody, 3, 'error', '加载失败: ' + payload);
        const td = tbody.children[0].children[0];
        assert.equal(td.children.length, 0, '不创建任何子元素');
        assert.equal(td._text, '加载失败: ' + payload);
    } finally { ctx.restore(); }
});

test('renderTableState 容器或 document 缺失时优雅返回', async () => {
    const ctx = setup();
    try {
        const m = await loadModule();
        assert.equal(m.renderTableState(null, 5, 'empty', 'x'), null);
        globalThis.document = null;
        const tbody = makeEl('tbody');
        assert.equal(m.renderTableState(tbody, 5, 'empty', 'x'), tbody);
        assert.equal(tbody.children.length, 0);
    } finally { ctx.restore(); }
});
