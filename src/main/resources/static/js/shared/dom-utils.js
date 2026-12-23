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

// Toast 统一收敛到 feedback.js（安全 textContent 渲染）；保留 re-export 兼容既有 import
export { showToast } from './feedback.js';
