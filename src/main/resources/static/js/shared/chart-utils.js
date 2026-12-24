/**
 * Chart 原地更新工具（实现层 module）。
 * - upsertChart：registry 中已有实例则替换 data/options 并 update()，不再 destroy + new，
 *   避免 20s 高频刷新时反复重建画布与事件监听。
 * - renderChartState / clearChartState：空 / 错误占位（隐藏 canvas + 覆盖提示文本），
 *   并给 canvas 写入 aria-label，供辅助技术读出当前状态。
 * 浏览器全局 Chart / document 通过 globalThis 访问，便于 Node 测试注入伪构造器与 DOM stub；
 * 不依赖 app.js。
 */
const STATE_META = {
    empty: { label: '暂无数据' },
    error: { label: '加载失败' }
};

function isPlainObject(value) {
    return value !== null && typeof value === 'object'
        && Object.prototype.toString.call(value) === '[object Object]';
}

function mergeOverrides(base, overrides) {
    const merged = { ...base };
    if (!isPlainObject(overrides)) return merged;
    Object.entries(overrides).forEach(([key, value]) => {
        merged[key] = isPlainObject(value) && isPlainObject(merged[key])
            ? mergeOverrides(merged[key], value)
            : value;
    });
    return merged;
}

/** 折线图 dataset 工厂：统一默认样式，差异通过 overrides 显式覆写（ADR 0071）。 */
export function lineDataset(label, data, color, overrides) {
    return {
        label,
        data,
        borderColor: color,
        backgroundColor: color + '20',
        tension: 0.3,
        borderWidth: 2,
        pointRadius: 1,
        ...(overrides || {})
    };
}

/** 折线图 config 工厂：默认 type/data/options，差异通过 overrides 深合并保真（ADR 0071）。 */
export function lineChartConfig(labels, datasets, overrides) {
    return mergeOverrides({
        type: 'line',
        data: { labels, datasets },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            animation: false,
            plugins: {
                legend: { position: 'bottom', labels: { boxWidth: 12, font: { size: 10 } } }
            },
            scales: {
                y: { beginAtZero: true }
            }
        }
    }, overrides);
}

function resolveCanvas(canvasOrId) {
    const doc = globalThis.document;
    if (typeof canvasOrId === 'string') {
        return doc && typeof doc.getElementById === 'function'
            ? doc.getElementById(canvasOrId) : null;
    }
    return canvasOrId || null;
}

function regGet(registry, key) {
    if (!registry) return null;
    return typeof registry.get === 'function' ? registry.get(key) : registry[key];
}

function regSet(registry, key, value) {
    if (!registry) return;
    if (typeof registry.set === 'function') registry.set(key, value);
    else registry[key] = value;
}

/**
 * 创建或原地更新图表。
 * @param {HTMLCanvasElement|string} canvasOrId canvas 元素或其 id
 * @param {object} config Chart 配置（{ type, data, options }）
 * @param {object|Map} registry 实例注册表（如 app.js 的 perfChartInstances）
 * @param {string} [keyOpt] 显式 registry key；缺省用 canvas.id 或 canvasOrId 字符串
 * @returns {object|null} Chart 实例；Chart 缺失或 canvas 不存在时返回 null
 */
export function upsertChart(canvasOrId, config, registry, keyOpt) {
    const Chart = globalThis.Chart;
    if (typeof Chart !== 'function') return null;
    const canvas = resolveCanvas(canvasOrId);
    if (!canvas) return null;

    const key = keyOpt || canvas.id || String(canvasOrId);
    const existing = regGet(registry, key);
    if (existing && typeof existing.update === 'function') {
        // 原地更新：直接替换 data/options，再 update()；绝不 destroy。
        if (config && config.data !== undefined) existing.data = config.data;
        if (config && config.options !== undefined) existing.options = config.options;
        existing.update();
        return existing;
    }

    const ctx = typeof canvas.getContext === 'function' ? canvas.getContext('2d') : canvas;
    const created = new Chart(ctx, config);
    regSet(registry, key, created);
    return created;
}

/**
 * 空 / 错误占位：隐藏 canvas，在其父节点放一个提示 div，并写 canvas 的 aria-label。
 * @returns {object|null} 占位 div（复用时返回同一个）；canvas 不存在返回 null
 */
export function renderChartState(canvasOrId, kind, message) {
    const doc = globalThis.document;
    const canvas = resolveCanvas(canvasOrId);
    if (!canvas || !doc || typeof doc.createElement !== 'function') return null;

    const meta = STATE_META[kind] || STATE_META.empty;
    const label = message == null ? meta.label : String(message);
    if (typeof canvas.setAttribute === 'function') canvas.setAttribute('aria-label', label);

    let holder = canvas.__chartStateHolder;
    if (!holder) {
        holder = doc.createElement('div');
        holder.className = 'chart-state text-center text-muted py-4';
        const parent = canvas.parentNode;
        if (parent && typeof parent.appendChild === 'function') parent.appendChild(holder);
        canvas.__chartStateHolder = holder;
    }
    if (typeof holder.setAttribute === 'function') holder.setAttribute('data-chart-state', kind);
    holder.textContent = label;
    if (holder.style) holder.style.display = '';
    if (canvas.style) canvas.style.display = 'none';
    return holder;
}

/** 恢复 canvas 显示并移除占位（正常数据渲染前调用）。 */
export function clearChartState(canvasOrId) {
    const canvas = resolveCanvas(canvasOrId);
    if (!canvas) return null;
    const holder = canvas.__chartStateHolder;
    if (holder) {
        if (typeof holder.remove === 'function') holder.remove();
        else if (holder.parentNode && typeof holder.parentNode.removeChild === 'function') {
            holder.parentNode.removeChild(holder);
        }
        canvas.__chartStateHolder = null;
    }
    if (canvas.style) canvas.style.display = '';
    if (typeof canvas.setAttribute === 'function') canvas.setAttribute('aria-label', '');
    return canvas;
}
