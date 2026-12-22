/**
 * 兼容桥（过渡期）。
 *
 * 设计原则：零破坏现有页面。
 * - app.js 的全部全局函数（fetchWithTimeout/getStoredCluster/... 等）保持原样不动；
 *   未迁移的页面与 156 处 onclick 仍依赖这些全局符号，照常可用。
 * - 本 module 只提供一个全新的命名空间 window.kafkamonitor，暴露共享层的导出
 *   （clusterContext / httpRequest / domUtils / pageRegistry），不覆盖、不改写 app.js 的任何全局符号。
 * - pageRegistry 供经典脚本 app.js 的 initPage() 通过 window.kafkamonitor.pageRegistry 访问。
 * - 新页面 module 直接 import 共享层；每迁完一个页面，再逐步删除 app.js 中对应的旧函数。
 */
import * as clusterContext from './cluster-context.js';
import * as httpRequest from './http-request.js';
import * as domUtils from './dom-utils.js';
import * as pageRegistry from './page-registry.js';

// 多个 module 可能各自 import 本 compat；先确保命名空间存在，再合并，避免丢字段。
window.kafkamonitor = window.kafkamonitor || {};
Object.assign(window.kafkamonitor, clusterContext, httpRequest, domUtils);
window.kafkamonitor.pageRegistry = pageRegistry;
