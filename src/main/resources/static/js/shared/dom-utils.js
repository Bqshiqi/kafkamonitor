/**
 * DOM 展示工具（实现层 module）。
 * 从 app.js 逐行迁入 formatNumber/escapeHtml/fmtTime；
 * showToast 收敛为 feedback.js 的 re-export，供页面 module 与 compat 桥共用。
 * 使用 globalThis.document 以便在 Node 测试里通过 stub 注入浏览器全局。
 */

export function formatNumber(num) {
    if (num === undefined || num === null) return '-';
    return num.toString().replace(/\B(?=(\d{3})+(?!\d))/g, ',');
}

/** 紧凑数字格式化：>=1000000 保留 1 位小数加 M，>=1000 保留 1 位小数加 K，其余原样返回。 */
export function formatCompact(n) {
    const num = n || 0;
    if (num >= 1000000) return (num / 1000000).toFixed(1) + 'M';
    if (num >= 1000) return (num / 1000).toFixed(1) + 'K';
    return num;
}

export function escapeHtml(str) {
    if (!str) return '';
    const div = globalThis.document.createElement('div');
    div.textContent = str;
    return div.innerHTML;
}

/** 后端时间字符串（yyyy-MM-ddTHH:mm:ss[.SSS]）格式化为 "yyyy-MM-dd HH:mm:ss" */
export function fmtTime(t) {
    if (!t) return '-';
    return String(t).replace('T', ' ').substring(0, 19);
}

/** HTML 属性值安全转义：同时转义 & < > " '，避免动态值截断双引号包裹的属性（ADR 0043）。 */
export function escapeAttr(str) {
    if (str === undefined || str === null) return '';
    return String(str)
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;')
        .replace(/'/g, '&#39;');
}

/** 构造声明式动作属性串（data-action + data-*），供 innerHTML 拼接；值统一走 escapeAttr。 */
export function actionAttrs(action, data = {}) {
    let out = ' data-action="' + escapeAttr(action) + '"';
    Object.entries(data || {}).forEach(function ([key, value]) {
        if (value === undefined || value === null) return;
        const attrKey = 'data-' + key.replace(/[A-Z]/g, c => '-' + c.toLowerCase());
        out += ' ' + attrKey + '="' + escapeAttr(value) + '"';
    });
    return out;
}

// Toast 统一收敛到 feedback.js（安全 textContent 渲染）；保留 re-export 兼容既有 import
export { showToast } from './feedback.js';
