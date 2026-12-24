// node --test 单元测试：chart-utils.js（data: URL 加载 ESM + 伪 Chart + document stub，无 npm 依赖）
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { loadSharedModule } = require('./helpers/esm-loader');

const MODULE_PATH = path.join(
    __dirname, '../../main/resources/static/js/shared/chart-utils.js');
const APP_PATH = path.join(__dirname, '../../main/resources/static/js/app.js');
const PAGES_DIR = path.join(__dirname, '../../main/resources/templates/pages');

function loadModule() {
    return loadSharedModule(MODULE_PATH);
}

function makeEl(tag) {
    return {
        tagName: String(tag).toUpperCase(),
        style: {},
        attributes: {},
        children: [],
        parentNode: null,
        _text: '',
        setAttribute(k, v) { this.attributes[k] = String(v); },
        getAttribute(k) { return this.attributes[k]; },
        appendChild(c) { this.children.push(c); c.parentNode = this; return c; },
        remove() {
            if (this.parentNode) {
                const i = this.parentNode.children.indexOf(this);
                if (i >= 0) this.parentNode.children.splice(i, 1);
                this.parentNode = null;
            }
        },
        getContext() { return { __fakeCtx: true }; },
        get textContent() { return this._text; },
        set textContent(v) { this._text = String(v); this.children = []; }
    };
}

class FakeChart {
    constructor(ctx, config) {
        this.ctx = ctx;
        this.data = config.data;
        this.options = config.options;
        this.updateCount = 0;
        this.destroyCount = 0;
        FakeChart.instances.push(this);
    }
    update() { this.updateCount++; }
    destroy() { this.destroyCount++; }
}

function setup() {
    const originalDoc = globalThis.document;
    const originalChart = globalThis.Chart;
    const canvas = makeEl('canvas');
    canvas.id = 'c1';
    const body = makeEl('body');
    body.appendChild(canvas);
    globalThis.document = {
        body,
        createElement(tag) { return makeEl(tag); },
        getElementById(id) { return id === canvas.id ? canvas : null; }
    };
    FakeChart.instances = [];
    globalThis.Chart = FakeChart;
    return {
        canvas, body,
        restore() {
            globalThis.document = originalDoc;
            globalThis.Chart = originalChart;
        }
    };
}

function config(tag) {
    return { type: 'line', data: { tag }, options: { animation: false } };
}

test('upsertChart 已有实例时原地 update，不 destroy、不重建', async () => {
    const ctx = setup();
    try {
        const m = await loadModule();
        const registry = {};
        const first = m.upsertChart('c1', config('a'), registry, 'perf_c1');
        const second = m.upsertChart('c1', config('b'), registry, 'perf_c1');
        assert.equal(second, first, '复用同一实例');
        assert.equal(first.destroyCount, 0, '绝不 destroy');
        assert.equal(first.updateCount, 1);
        assert.equal(first.data.tag, 'b', 'data 被原地替换');
        assert.equal(first.options.animation, false);
        assert.equal(FakeChart.instances.length, 1, '没有 new 第二个 Chart');
        assert.equal(registry['perf_c1'], first);
    } finally { ctx.restore(); }
});

test('registry 无实例时创建并存入（支持 Map）', async () => {
    const ctx = setup();
    try {
        const m = await loadModule();
        const registry = new Map();
        const c = m.upsertChart('c1', config('a'), registry, 'k1');
        assert.equal(FakeChart.instances.length, 1);
        assert.equal(c.updateCount, 0);
        assert.equal(registry.get('k1'), c);
        const again = m.upsertChart('c1', config('b'), registry, 'k1');
        assert.equal(again, c);
        assert.equal(c.updateCount, 1);
    } finally { ctx.restore(); }
});

test('renderChartState 空/错误占位：隐藏 canvas + aria-label + 复用占位', async () => {
    const ctx = setup();
    try {
        const m = await loadModule();
        const holderEmpty = m.renderChartState('c1', 'empty', '暂无数据');
        assert.equal(ctx.canvas.style.display, 'none');
        assert.equal(ctx.canvas.getAttribute('aria-label'), '暂无数据');
        assert.equal(holderEmpty.textContent, '暂无数据');
        assert.equal(holderEmpty.getAttribute('data-chart-state'), 'empty');
        assert.equal(ctx.body.children.length, 2, '占位 div 已挂到父节点');

        const holderError = m.renderChartState('c1', 'error', '加载失败');
        assert.equal(holderError, holderEmpty, '第二次复用同一占位');
        assert.equal(holderError.getAttribute('data-chart-state'), 'error');
        assert.equal(ctx.canvas.getAttribute('aria-label'), '加载失败');
        assert.equal(ctx.body.children.length, 2, '未重复追加占位');
    } finally { ctx.restore(); }
});

test('renderChartState 默认文案与 clearChartState 恢复', async () => {
    const ctx = setup();
    try {
        const m = await loadModule();
        m.renderChartState('c1', 'empty');
        assert.equal(ctx.canvas.getAttribute('aria-label'), '暂无数据');
        m.clearChartState('c1');
        assert.equal(ctx.canvas.style.display, '');
        assert.equal(ctx.canvas.getAttribute('aria-label'), '');
        assert.equal(ctx.body.children.length, 1, '占位已移除');
        assert.equal(ctx.canvas.__chartStateHolder, null);
    } finally { ctx.restore(); }
});

test('缺省 key 按 canvasOrId 字符串 / canvas.id 匹配，显式 key 与之隔离', async () => {
    const ctx = setup();
    try {
        const m = await loadModule();
        const registry = {};
        const first = m.upsertChart('c1', config('a'), registry);
        assert.equal(registry['c1'], first, '字符串 id 即缺省 key');
        const again = m.upsertChart(ctx.canvas, config('b'), registry);
        assert.equal(again, first, 'canvas.id 与字符串 id 命中同一 key');
        assert.equal(first.updateCount, 1);
        assert.equal(first.destroyCount, 0);

        const other = m.upsertChart('c1', config('c'), registry, 'line_c1');
        assert.notEqual(other, first, '显式 key 不复用缺省 key 的实例');
        assert.equal(registry['line_c1'], other);
        assert.equal(FakeChart.instances.length, 2);
        const third = m.upsertChart(ctx.canvas, config('d'), registry, 'line_c1');
        assert.equal(third, other, '同一显式 key 复用');
        assert.equal(other.updateCount, 1);
        assert.equal(first.updateCount, 1, '互不干扰');
    } finally { ctx.restore(); }
});

test('契约：app.js 与 4 个模板全量接入 upsertChart，仅保留两处空状态占位 Chart', () => {
    const app = fs.readFileSync(APP_PATH, 'utf8');
    const pages = ['broker-health.html', 'consumption-stat.html', 'inspection-report.html']
        .map(f => fs.readFileSync(path.join(PAGES_DIR, f), 'utf8'));
    const all = [app, ...pages].join('\n');

    assert.equal((app.match(/cu\.upsertChart\(/g) || []).length, 8, 'app.js 8 处经典脚本接入');
    for (const key of ['brokerStatus', 'topicPartition', 'consumerLag']) {
        assert.ok(app.includes("chartInstances, '" + key + "')"), '缺少 registry key: ' + key);
    }
    for (const src of pages) {
        assert.match(src, /import \{ upsertChart \} from '\/js\/shared\/chart-utils\.js'/);
        assert.match(src, /upsertChart\(canvas, \{/);
        assert.equal(/\.destroy\(\)/.test(src), false, '模板不应残留 destroy');
    }
    // 两处空状态伪造 Chart 按 ADR 0061 原样保留（bar/line type 不同，不能原地 update）
    assert.equal((all.match(/new Chart\(/g) || []).length, 2);
    assert.match(app, /__emptyStateChart/);
});

test('Chart 未定义时 upsertChart 返回 null，不抛错', async () => {
    const ctx = setup();
    try {
        delete globalThis.Chart;
        const m = await loadModule();
        assert.equal(m.upsertChart('c1', config('a'), {}), null);
    } finally { ctx.restore(); }
});

test('lineDataset 默认值与 overrides 浅合并保真', async () => {
    const m = await loadModule();
    assert.deepStrictEqual(m.lineDataset('系列A', [1, null, 3], '#6366f1'), {
        label: '系列A',
        data: [1, null, 3],
        borderColor: '#6366f1',
        backgroundColor: '#6366f120',
        tension: 0.3,
        borderWidth: 2,
        pointRadius: 1
    });
    const overridden = m.lineDataset('系列B', [4], '#10b981', {
        backgroundColor: 'rgba(16,185,129,0.12)',
        yAxisID: 'y1',
        borderDash: [5, 3],
        fill: false,
        pointRadius: 0,
        pointHoverRadius: 4,
        spanGaps: true
    });
    assert.deepStrictEqual(overridden, {
        label: '系列B',
        data: [4],
        borderColor: '#10b981',
        backgroundColor: 'rgba(16,185,129,0.12)',
        tension: 0.3,
        borderWidth: 2,
        pointRadius: 0,
        yAxisID: 'y1',
        borderDash: [5, 3],
        fill: false,
        pointHoverRadius: 4,
        spanGaps: true
    });
});

test('lineChartConfig 默认值与 overrides 深合并保真（双 Y 轴/字号/legend 位置）', async () => {
    const m = await loadModule();
    const labels = ['t1', 't2'];
    const ds = [m.lineDataset('IO使用率 (%)', [1, 2], '#6366f1')];
    const base = m.lineChartConfig(labels, ds);
    assert.deepStrictEqual(base, {
        type: 'line',
        data: { labels, datasets: ds },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            animation: false,
            plugins: { legend: { position: 'bottom', labels: { boxWidth: 12, font: { size: 10 } } } },
            scales: { y: { beginAtZero: true } }
        }
    });

    const callback = v => v + '%';
    const overrides = {
        options: {
            interaction: { mode: 'index', intersect: false },
            plugins: { legend: { position: 'top', labels: { boxWidth: 12, font: { size: 9 } } } },
            scales: {
                y: { position: 'left', title: { display: true, text: '百分比 (%)', font: { size: 9 } }, ticks: { font: { size: 9 }, callback } },
                y1: { position: 'right', beginAtZero: true, grid: { drawOnChartArea: false }, title: { display: true, text: '连接数 / 速率', font: { size: 9 } }, ticks: { font: { size: 9 } } },
                x: { ticks: { font: { size: 9 }, maxRotation: 0, maxTicksLimit: 10, autoSkip: true } }
            }
        }
    };
    const dual = m.lineChartConfig(labels, ds, overrides);
    assert.deepStrictEqual(dual, {
        type: 'line',
        data: { labels, datasets: ds },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            animation: false,
            interaction: { mode: 'index', intersect: false },
            plugins: { legend: { position: 'top', labels: { boxWidth: 12, font: { size: 9 } } } },
            scales: {
                y: { position: 'left', beginAtZero: true, title: { display: true, text: '百分比 (%)', font: { size: 9 } }, ticks: { font: { size: 9 }, callback } },
                y1: { position: 'right', beginAtZero: true, grid: { drawOnChartArea: false }, title: { display: true, text: '连接数 / 速率', font: { size: 9 } }, ticks: { font: { size: 9 } } },
                x: { ticks: { font: { size: 9 }, maxRotation: 0, maxTicksLimit: 10, autoSkip: true } }
            }
        }
    });
    assert.strictEqual(dual.options.scales.y.ticks.callback, callback, '函数型 override 不被克隆');
    assert.deepStrictEqual(base.options, {
        responsive: true,
        maintainAspectRatio: false,
        animation: false,
        plugins: { legend: { position: 'bottom', labels: { boxWidth: 12, font: { size: 10 } } } },
        scales: { y: { beginAtZero: true } }
    }, 'overrides 不污染默认配置');
    assert.equal(overrides.options.scales.y.position, 'left');
});

test('契约：6 处折线图调用点与 compat 桥均接入工厂', () => {
    const app = fs.readFileSync(APP_PATH, 'utf8');
    const cs = fs.readFileSync(path.join(PAGES_DIR, 'consumption-stat.html'), 'utf8');
    const compat = fs.readFileSync(path.join(path.dirname(MODULE_PATH), 'compat.js'), 'utf8');
    assert.equal((app.match(/cu\.lineChartConfig\(/g) || []).length, 4, 'app.js 4 处 config 工厂');
    assert.equal((cs.match(/lineChartConfig\(/g) || []).length, 2, 'consumption-stat.html 2 处 config 工厂');
    assert.equal((app.match(/cu\.lineDataset\(/g) || []).length, 4, 'app.js 4 处 dataset 工厂');
    assert.equal((cs.match(/lineDataset\(/g) || []).length, 3, 'consumption-stat.html 3 处 dataset 工厂');
    assert.match(compat, /window\.kafkamonitor\.lineChartConfig = chartUtils\.lineChartConfig/);
    assert.match(compat, /window\.kafkamonitor\.lineDataset = chartUtils\.lineDataset/);
});
