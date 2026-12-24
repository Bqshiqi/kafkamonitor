/**
 * 表格分页与列排序 seam（纯函数实现层 module）。
 *
 * 提供三个互不依赖业务/后端的纯函数：
 *   - paginate(rows, page, size)  分页切片与边界归一化
 *   - sortRows(rows, key, dir)    稳定排序（支持嵌套 key、缺失值）
 *   - renderState(container, kind, count, options)  空态 / 共 N 条提示（DOM API）
 *   - renderTableState(tbody, colspan, kind, message) 表格空/加载/错误态单行（DOM API）
 *
 * 约定：仅 renderState / renderTableState 读取 globalThis.document（用 DOM API 渲染）；
 * 不导入 app.js、不访问后端，便于 Node 测试通过 stub 直接注入。
 */

/** 读取可能嵌套的 key（'a.b.c'）；缺失返回 undefined。 */
function getValue(row, key) {
    if (key === null || key === undefined || key === '') return undefined;
    let cur = row;
    const parts = String(key).split('.');
    for (let i = 0; i < parts.length; i++) {
        if (cur === null || cur === undefined) return undefined;
        cur = cur[parts[i]];
    }
    return cur;
}

/** 比较两个“存在”的值：数字/数字字符串按数值，其余按字符串字典序。 */
function comparePresent(a, b) {
    if (a === b) return 0;
    if (typeof a === 'number' && typeof b === 'number') return a - b;
    const na = Number(a);
    const nb = Number(b);
    if (a !== '' && b !== '' && !Number.isNaN(na) && !Number.isNaN(nb)) return na - nb;
    const sa = String(a);
    const sb = String(b);
    return sa < sb ? -1 : sa > sb ? 1 : 0;
}

/**
 * 稳定分页：返回当前页切片与归一化后的分页元数据，不修改原数组。
 *
 * 边界约定：
 *   - page < 1 归一化为 1；page > totalPages 归一化为 totalPages。
 *   - size 非正整数时退化为“全部行”（total 为 0 时取 1）。
 *   - 空数组 totalPages = 0，page = 1，start = end = 0。
 *   - start/end 为 0 基切片下标（end 不含），满足 rows.slice(start, end) === 返回值 rows。
 */
export function paginate(rows, page, size) {
    const list = Array.isArray(rows) ? rows : [];
    const total = list.length;
    const sz = (Number.isFinite(size) && size >= 1) ? Math.floor(size) : (total || 1);
    const totalPages = total === 0 ? 0 : Math.ceil(total / sz);

    let p = Number.isFinite(page) ? Math.floor(page) : 1;
    if (p < 1) p = 1;
    if (totalPages > 0 && p > totalPages) p = totalPages;

    const start = total === 0 ? 0 : (p - 1) * sz;
    const end = Math.min(start + sz, total);
    return {
        rows: list.slice(start, end), // 新数组，绝不改动入参
        page: p,
        size: sz,
        total: total,
        totalPages: totalPages,
        start: start,
        end: end
    };
}

/**
 * 稳定排序：相等 key 保原序；dir 'asc'|'desc'（非法值按 asc）；
 * 支持嵌套 key（'a.b'）与缺失值（null/undefined 恒排末尾，不受方向影响）。
 * 返回新数组，不修改原数组。
 */
export function sortRows(rows, key, dir) {
    const list = Array.isArray(rows) ? rows : [];
    const decorated = list.map(function (row, i) { return { row: row, i: i }; });
    if (key === null || key === undefined || key === '') {
        return decorated.map(function (entry) { return entry.row; });
    }
    const direction = dir === 'desc' ? 'desc' : 'asc';

    decorated.sort(function (a, b) {
        const av = getValue(a.row, key);
        const bv = getValue(b.row, key);
        const aMissing = av === null || av === undefined;
        const bMissing = bv === null || bv === undefined;
        let cmp;
        if (aMissing && bMissing) cmp = 0;
        else if (aMissing) cmp = 1;   // 缺失值恒排末尾
        else if (bMissing) cmp = -1;
        else {
            cmp = comparePresent(av, bv);
            if (direction === 'desc') cmp = -cmp;
        }
        // 稳定兜底：相等 key 按原始下标，不受方向影响
        return cmp === 0 ? a.i - b.i : cmp;
    });
    return decorated.map(function (entry) { return entry.row; });
}

/**
 * 用 DOM API 渲染空态 / 共 N 条提示（textContent 注入，不拼 HTML）。
 *   - kind 'empty'：渲染 options.message || '暂无数据'
 *   - kind 'count'：渲染 options.message || ('共 ' + count + ' 条')
 *   - kind 'none' ：不渲染、不改动容器
 * 容器缺失时优雅返回 container；仅依赖 globalThis.document。
 */
export function renderState(container, kind, count, options) {
    if (!container) return container;
    const doc = globalThis.document;
    if (!doc || typeof doc.createElement !== 'function') return container;
    if (kind === 'none') return container;

    const opts = options || {};
    let message;
    if (opts.message !== null && opts.message !== undefined) {
        message = String(opts.message);
    } else if (kind === 'empty') {
        message = '暂无数据';
    } else {
        message = '共 ' + (count === null || count === undefined ? 0 : count) + ' 条';
    }

    container.textContent = '';
    const wrap = doc.createElement('div');
    wrap.className = 'table-state table-state-' + (kind === 'empty' ? 'empty' : 'count');
    const text = doc.createElement('span');
    text.textContent = message;
    wrap.appendChild(text);
    container.appendChild(wrap);
    return container;
}

/** 表格状态行 class 映射：empty 为居中空态，muted 为普通提示，error 为错误提示。 */
const TABLE_STATE_CLASSES = {
    empty: 'text-center text-muted py-3',
    muted: 'text-muted',
    error: 'text-danger'
};

/**
 * 用 DOM API 渲染表格空/加载/错误态单行（textContent 注入，不拼 HTML）。
 *   - kind 'empty' | 'muted' | 'error'，或直接传自定义 class 字符串
 *   - message 原样文本写入 td，防止 e.message 等内容注入
 * 清空 tbody 后追加 <tr><td colspan="..." class="...">message</td></tr>；
 * tbody 缺失或 document 不可用时优雅返回 tbody。
 */
export function renderTableState(tbody, colspan, kind, message) {
    if (!tbody) return tbody;
    const doc = globalThis.document;
    if (!doc || typeof doc.createElement !== 'function') return tbody;
    tbody.textContent = '';
    const tr = doc.createElement('tr');
    const td = doc.createElement('td');
    td.setAttribute('colspan', colspan === null || colspan === undefined ? 1 : colspan);
    td.className = TABLE_STATE_CLASSES[kind] || String(kind || 'text-muted');
    td.textContent = message === null || message === undefined ? '' : String(message);
    tr.appendChild(td);
    tbody.appendChild(tr);
    return tbody;
}
