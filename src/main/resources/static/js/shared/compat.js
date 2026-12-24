/**
 * 兼容桥（过渡期）。
 *
 * 设计原则：零破坏现有页面。
 * - app.js 的全部全局函数（fetchWithTimeout/getStoredCluster/... 等）保持原样不动；
 *   未迁移的页面与 156 处 onclick 仍依赖这些全局符号，照常可用。
 * - 本 module 只提供一个全新的命名空间 window.kafkamonitor，暴露共享层的导出
 *   （clusterContext / httpRequest / domUtils / pageRegistry / feedback / poller / chart-utils），
 *   不覆盖 app.js 的任何全局符号，唯一例外是显式将 window.showToast 指向 feedback.showToast，
 *   供 app.js 经典脚本委托安全实现。
 * - pageRegistry 供经典脚本 app.js 的 initPage() 通过 window.kafkamonitor.pageRegistry 访问。
 * - 新页面 module 直接 import 共享层；每迁完一个页面，再逐步删除 app.js 中对应的旧函数。
 */
import * as clusterContext from './cluster-context.js';
import * as httpRequest from './http-request.js';
import * as domUtils from './dom-utils.js';
import * as pageRegistry from './page-registry.js';
import * as feedback from './feedback.js';
import * as poller from './poller.js';
import * as chartUtils from './chart-utils.js';
import * as tableUtils from './table-utils.js';
import { installActionDelegate } from './action-delegate.js';

// document 级事件委托（deferred 执行，早于任何用户交互）；不覆盖全局符号。
installActionDelegate();

// 多个 module 可能各自 import 本 compat；先确保命名空间存在，再合并，避免丢字段。
window.kafkamonitor = window.kafkamonitor || {};
Object.assign(window.kafkamonitor, clusterContext, httpRequest, domUtils, feedback, tableUtils);
window.kafkamonitor.pageRegistry = pageRegistry;
// 轮询调度与 Chart 原地更新：经典脚本通过命名空间调用，module 页直接 import 源模块。
window.kafkamonitor.poller = poller;
window.kafkamonitor.upsertChart = chartUtils.upsertChart;
window.kafkamonitor.lineChartConfig = chartUtils.lineChartConfig;
window.kafkamonitor.lineDataset = chartUtils.lineDataset;
window.kafkamonitor.renderChartState = chartUtils.renderChartState;
window.kafkamonitor.clearChartState = chartUtils.clearChartState;
window.showToast = feedback.showToast;
