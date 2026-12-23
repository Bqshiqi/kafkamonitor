const API_BASE = '/api/kafka';
let currentCluster = 'default';

// 存储Topic列表缓存
let topicsCache = [];

// ==================== 集群选择（登录后先进入集群门户） ====================
const CLUSTER_STORAGE_KEY = 'kafkaMonitorCluster';
const CLUSTER_PORTAL_PATH = '/page/clusters';

/** 是否为集群选择门户页（优先按页面元素判断，路径判断兜底） */
function isPortalPage() {
    if (document.getElementById('portalClusters')) return true;
    return window.location.pathname.indexOf(CLUSTER_PORTAL_PATH) === 0;
}

/** 是否为集群配置页（不需要先选集群） */
function isClusterConfigPage() {
    return window.location.pathname.indexOf('/page/cluster-config') === 0;
}

/** 是否为系统管理页（用户/角色/审计，不需要先选集群） */
function isSystemPage() {
    var p = window.location.pathname;
    return p.indexOf('/page/users') === 0 || p.indexOf('/page/roles') === 0 || p.indexOf('/page/audit') === 0;
}

/** 当前页是否必须先选定集群 */
function requiresCluster() {
    return !isPortalPage() && !isClusterConfigPage() && !isSystemPage();
}

function getStoredCluster() {
    return localStorage.getItem(CLUSTER_STORAGE_KEY) || '';
}

function setStoredCluster(name) {
    localStorage.setItem(CLUSTER_STORAGE_KEY, name);
}

function clearStoredCluster() {
    localStorage.removeItem(CLUSTER_STORAGE_KEY);
}

/** 在门户页选择集群并进入监控（默认落到当前集群总览） */
function enterCluster(name) {
    if (!name) return;
    setStoredCluster(name);
    window.location.href = '/page/overview';
}

/** 返回门户重新选择集群 */
function switchCluster() {
    clearStoredCluster();
    window.location.href = CLUSTER_PORTAL_PATH;
}

// 侧边栏折叠切换
function toggleSidebar() {
    var sidebar = document.querySelector('.sidebar');
    var icon = sidebar.querySelector('.sidebar-toggle i');
    var isCollapsed = sidebar.classList.toggle('collapsed');

    if (isCollapsed) {
        icon.className = 'bi bi-chevron-double-right';
        sidebar.querySelector('.sidebar-toggle').title = '展开侧边栏';
    } else {
        icon.className = 'bi bi-chevron-double-left';
        sidebar.querySelector('.sidebar-toggle').title = '折叠侧边栏';
    }

    // 持久化状态
    localStorage.setItem('sidebar-collapsed', isCollapsed ? '1' : '0');
}

// 页面加载时恢复侧边栏状态
document.addEventListener('DOMContentLoaded', function() {
    if (localStorage.getItem('sidebar-collapsed') === '1') {
        var sidebar = document.querySelector('.sidebar');
        if (sidebar) {
            sidebar.classList.add('collapsed');
            var icon = sidebar.querySelector('.sidebar-toggle i');
            if (icon) {
                icon.className = 'bi bi-chevron-double-right';
            }
            var btn = sidebar.querySelector('.sidebar-toggle');
            if (btn) btn.title = '展开侧边栏';
        }
    }
});

// 侧边栏滚动位置保持
// 侧边栏整栏滚动（品牌区、底部卡片一起滚）。点击菜单跳转后页面重建、scrollTop 归零，
// 看起来像「左侧跳了一下」；这里把它记在 sessionStorage，每次加载还原，点击前后左侧不动。
document.addEventListener('DOMContentLoaded', function() {
    var SIDEBAR_SCROLL_KEY = 'sidebar-scroll-top';
    var sidebar = document.querySelector('.sidebar');
    if (!sidebar) return;
    // 折叠态（仅图标）高度与展开态不同，不做还原/记忆，避免把展开态的位置覆盖掉
    if (sidebar.classList.contains('collapsed')) return;

    var saved = parseInt(sessionStorage.getItem(SIDEBAR_SCROLL_KEY) || '0', 10);
    if (saved > 0) sidebar.scrollTop = saved;

    sidebar.addEventListener('scroll', function() {
        sessionStorage.setItem(SIDEBAR_SCROLL_KEY, String(sidebar.scrollTop));
    }, { passive: true });
});

// 页面初始化：根据 URL 路径加载对应数据（先匹配更具体的路径）
async function initPage() {
    var path = window.location.pathname;

    // 页面注册 seam：初始化入口统一走 pageRegistry，不再按全局函数名 dispatch。
    // 页面 module / 注册脚本在 DOMContentLoaded 前已完成注册；compat.js 也已挂好命名空间。
    // pageKey 取 pathname 文件名（如 /page/alerts -> alerts）。
    const pageKey = path.split('/').filter(Boolean).pop() || '';
    const registry = window.kafkamonitor && window.kafkamonitor.pageRegistry;
    const runPageInit = function () {
        if (registry && typeof registry.runPageInitializer === 'function') {
            registry.runPageInitializer(pageKey);
        }
    };

    // 集群选择门户：只需加载集群列表，无需已选集群
    if (isPortalPage()) {
        loadPortalClusters();
        initPortalViewFromUrl();
        return;
    }

    // 除门户 / 集群配置外，其余页面必须先选定集群，否则回到门户
    var needCluster = requiresCluster();
    if (needCluster && !getStoredCluster()) {
        window.location.replace(CLUSTER_PORTAL_PATH);
        return;
    }

    // 加载集群配置：校验并落地当前集群（已选集群被删除/停用时会回到门户）
    try {
        await ensureClustersLoaded();
    } catch (e) {
        console.warn('初始化集群配置失败:', e);
    }
    if (needCluster && !getStoredCluster()) return; // 已被重定向回门户

    if (path.includes('/page/cluster-config')) {
        loadClusterConfigs();
    } else if (path.includes('/page/topics')) {
        loadTopics();
    } else if (path.includes('/page/consumers')) {
        loadConsumerGroups();
    } else if (path.includes('/page/performance')) {
        loadPerformanceMetrics();
        // 按开关状态启动自动刷新
        const autoEl = document.getElementById('perfAutoRefresh');
        if (autoEl && autoEl.checked) togglePerfAutoRefresh(true);
    } else if (path.includes('/page/messages')) {
        loadTopicSelects();
    } else if (path.includes('/page/producers')) {
        // 注意：必须在 /page/producer 之前判断，否则会被其匹配
        loadProducers();
        const pAutoEl = document.getElementById('producerAutoRefresh');
        if (pAutoEl && pAutoEl.checked) toggleProducerAutoRefresh(true);
    } else if (path.includes('/page/producer')) {
        loadTopicSelects();
    } else if (path.includes('/page/monitor')) {
        loadMonitorCharts();
    } else if (path.includes('/page/connect')) {
        loadConnectors();
    } else if (path.endsWith('/page/acl')) {
        // 注意：用 endsWith 精确匹配，避免被 /page/alerts 的 includes 规则命中
        runPageInit();
    } else if (path.includes('/page/overview')) {
        // 集群总览（当前集群）：二级页签 总览 / 节点 / 拓扑，按页签懒加载
        initClusterTabs();
    } else if (path.includes('/page/alerts')) {
        runPageInit();
    } else if (path.includes('/page/broker-health')) {
        runPageInit();
    } else if (path.includes('/page/rebalance')) {
        runPageInit();
    } else if (path.includes('/page/inspection-report')) {
        runPageInit();
    } else if (path.includes('/page/consumption-stat')) {
        runPageInit();
    } else if (path.includes('/page/users')) {
        runPageInit();
    } else if (path.includes('/page/roles')) {
        runPageInit();
    } else if (path.includes('/page/audit')) {
        runPageInit();
    } else {
        console.warn('initPage 未匹配到页面加载逻辑, path =', path);
    }

    // 当前集群就绪后再启动告警轮询（只针对所选集群）
    if (requiresCluster() && getStoredCluster()) {
        startAlertPolling();
    }
}

// 页面加载时自动初始化
document.addEventListener('DOMContentLoaded', function() {
    initPage();
});

/** 经典脚本侧轮询入口：优先用 compat 暴露的 poller（可见性门控 + 失败退避），缺失时退回 setInterval。 */
function kmPoll(key, fn, intervalMs) {
    var p = window.kafkamonitor && window.kafkamonitor.poller;
    if (p && typeof p.poll === 'function') return p.poll(key, fn, intervalMs);
    var id = setInterval(fn, intervalMs);
    return {
        start: function () { return this; },
        stop: function () { clearInterval(id); return this; },
        isRunning: function () { return true; }
    };
}

/** 经典脚本侧 Chart 工具入口：compat 未就绪时返回 null，调用方保留原 destroy+new 兜底。 */
function kmChartUtils() {
    var km = window.kafkamonitor;
    return km && typeof km.upsertChart === 'function' ? km : null;
}

// 全局告警轮询：每 30 秒检查当前集群未恢复的告警事件，通过 Toast 提示（避免重复打扰）
let alertPollStarted = false;
function startAlertPolling() {
    if (alertPollStarted) return;
    if (isPortalPage()) return; // 门户页尚未选定集群，不轮询
    alertPollStarted = true;
    pollAlerts();
    kmPoll('alerts', pollAlerts, 30000);
}
async function pollAlerts() {
    if (!currentCluster) return;
    // 角标与事件轮询并发，避免串行等待造成两次往返叠加
    refreshAlertBadge();
    try {
        const res = await fetchWithTimeout('/api/alerts/events?status=FIRING&cluster=' + encodeURIComponent(currentCluster));
        const data = await res.json();
        if (data.success && data.events) {
            const seen = JSON.parse(localStorage.getItem('alertSeenIds') || '[]');
            const seenSet = new Set(seen);
            let changed = false;
            data.events.forEach(function (ev) {
                if (!seenSet.has(ev.id)) {
                    seenSet.add(ev.id);
                    changed = true;
                    const color = ev.severity === 'CRITICAL' ? 'danger' : (ev.severity === 'WARNING' ? 'warning' : 'info');
                    showToast('[' + ev.severity + '] ' + ev.clusterName + ': ' + ev.message, color);
                }
            });
            if (changed) {
                localStorage.setItem('alertSeenIds', JSON.stringify(Array.from(seenSet).slice(-200)));
            }
        }
    } catch (e) { /* 忽略轮询错误 */ }
}

/** 刷新侧边栏「告警中心」未读角标（当前集群，系统内通知） */
async function refreshAlertBadge() {
    const badge = document.getElementById('navAlertBadge');
    if (!badge) return;
    if (!currentCluster) { badge.style.display = 'none'; return; }
    try {
        const res = await fetchWithTimeout('/api/alerts/events/unread-count?cluster=' + encodeURIComponent(currentCluster));
        const data = await res.json();
        if (!data.success) return;
        const n = data.count || 0;
        badge.textContent = n > 99 ? '99+' : n;
        badge.style.display = n > 0 ? '' : 'none';
    } catch (e) { /* 忽略角标刷新错误 */ }
}

// 离开页面时关闭 WebSocket 并停止全部统一轮询
window.addEventListener('beforeunload', function() {
    disconnectMonitorWebSocket();
    var p = window.kafkamonitor && window.kafkamonitor.poller;
    if (p && typeof p.stopAll === 'function') p.stopAll();
});

// 确保集群配置已加载到缓存
async function ensureClustersLoaded() {
    if (allClustersCache.length === 0) {
        await loadClusterConfigs();
    }
}

// 加载Brokers
async function loadBrokers() {
    try {
        // 确保集群配置已加载
        await ensureClustersLoaded();
        // 检查是否有可用集群
        if (!hasEnabledClusters()) {
            showNoEnabledClusters('#brokersTable tbody', 5);
            if (document.getElementById('brokerCount')) document.getElementById('brokerCount').textContent = '0';
            if (document.getElementById('brokerOnlineCount')) document.getElementById('brokerOnlineCount').textContent = '0';
            if (document.getElementById('brokerOfflineCount')) document.getElementById('brokerOfflineCount').textContent = '0';
            return;
        }
        showLoading();
        const response = await fetchWithTimeout(`${API_BASE}/${currentCluster}/brokers`);
        const data = await response.json();

        if (data.success) {
            const tbody = document.querySelector('#brokersTable tbody');
            if (!tbody) { hideLoading(); return; }
            tbody.innerHTML = '';

            const brokers = data.data || [];
            const totalCount = brokers.length;
            const onlineCount = brokers.filter(b => b.status === 'online').length;
            const offlineCount = totalCount - onlineCount;

            // 更新统计（防御性写入，防止 DOM 元素不存在时报错）
            const elTotal = document.getElementById('brokerCount');
            const elOnline = document.getElementById('brokerOnlineCount');
            const elOffline = document.getElementById('brokerOfflineCount');
            if (elTotal) elTotal.textContent = totalCount;
            if (elOnline) elOnline.textContent = onlineCount;
            if (elOffline) elOffline.textContent = offlineCount;

            if (totalCount === 0) {
                tbody.innerHTML = `
                    <tr>
                        <td colspan="5" class="text-center py-5">
                            <div class="empty-state">
                                <i class="bi bi-hdd"></i>
                                <h5>暂无节点</h5>
                                <p class="text-muted">当前集群没有Broker节点</p>
                            </div>
                        </td>
                    </tr>
                `;
            } else {
                brokers.forEach(broker => {
                    const row = tbody.insertRow();
                    const isOnline = broker.status === 'online';
                    const hasStatus = broker.status !== undefined && broker.status !== null;
                    const statusBadge = hasStatus
                        ? (isOnline
                            ? '<span class="badge bg-success"><i class="bi bi-check-circle me-1"></i>在线</span>'
                            : '<span class="badge bg-danger"><i class="bi bi-x-circle me-1"></i>离线</span>')
                        : '<span class="badge bg-secondary"><i class="bi bi-question-circle me-1"></i>未知</span>';

                    row.innerHTML = `
                        <td><span class="broker-id">${broker.id}</span></td>
                        <td>${broker.host}</td>
                        <td>${broker.port}</td>
                        <td>${broker.rack || '<span class="text-muted">-</span>'}</td>
                        <td>${statusBadge}</td>
                    `;

                    // 离线节点整行变淡
                    if (!isOnline) {
                        row.style.opacity = '0.55';
                    }
                });
            }
        } else {
            showToast('加载失败: ' + data.error, 'error');
        }
        hideLoading();
    } catch (error) {
        console.error('[loadClusterConfigs] 错误堆栈:', error.stack);
        hideLoading();
        showToast('请求失败: ' + error.message, 'error');
    }
}

// 加载Topics
async function loadTopics() {
    try {
        await ensureClustersLoaded();
        if (!hasEnabledClusters()) {
            showNoEnabledClusters('#topicsTable tbody', 5);
            return;
        }
        showLoading();
        const response = await fetchWithTimeout(`${API_BASE}/${currentCluster}/topics`);
        const data = await response.json();

        if (data.success) {
            topicsCache = data.data;
            loadTopicSelects(); // 同步刷新下拉框
            const tbody = document.querySelector('#topicsTable tbody');
            tbody.innerHTML = '';

            if (!data.data || data.data.length === 0) {
                tbody.innerHTML = `
                    <tr><td colspan="5" class="text-center py-5">
                        <div class="empty-state"><i class="bi bi-inbox"></i>
                            <h5>暂无Topic</h5><p class="text-muted">点击"创建Topic"按钮创建Topic</p>
                        </div>
                    </td></tr>`;
                hideLoading();
                updateTopicsBatchBar();
                return;
            }

            // 直接使用 API 返回的 partition/replicationFactor（已在后端批量获取）
            for (const topic of data.data) {
                const partitionCount = topic.partitions ? topic.partitions.length : 0;
                const replicationFactor = topic.partitions && topic.partitions.length > 0
                    ? topic.partitions[0].replicas.length : 0;

                const row = tbody.insertRow();
                row.innerHTML = `
                    <td><input type="checkbox" class="form-check-input topic-row-check" value="${escapeHtml(topic.name)}"
                        ${topic.internal ? 'disabled title="内部 Topic 不参与批量运维"' : 'onchange="updateTopicsBatchBar()"'}></td>
                    <td><span class="topic-name">${escapeHtml(topic.name)}</span>
                        ${topic.internal ? '<span class="badge badge-secondary ms-2">内部</span>' : ''}
                    </td>
                    <td>${partitionCount}</td>
                    <td>${replicationFactor}</td>
                    <td>
                        <div class="action-buttons">
                            <button class="btn-info-action" data-action="viewTopicDetail" data-name="${escapeHtml(topic.name)}">
                                <i class="bi bi-eye"></i> 详情
                            </button>
                            ${!topic.internal ? `
                            ${can('topic:alter') ? `
                            <button class="btn-success-action" data-action="openTopicConfigModal" data-name="${escapeHtml(topic.name)}">
                                <i class="bi bi-sliders"></i> 配置
                            </button>` : ''}
                            <button class="btn-warning-action" data-action="openPartitionModal" data-name="${escapeHtml(topic.name)}" data-count="${partitionCount}">
                                <i class="bi bi-distribute-vertical"></i> 分区运维
                            </button>
                            <button class="btn-danger-action" data-action="deleteTopic" data-name="${escapeHtml(topic.name)}">
                                <i class="bi bi-trash"></i> 删除
                            </button>` : ''}
                        </div>
                    </td>`;
            }
            updateTopicsBatchBar();
        } else {
            showToast('加载失败: ' + data.error, 'error');
        }
        hideLoading();
    } catch (error) {
        console.error('[loadClusterConfigs] 错误堆栈:', error.stack);
        hideLoading();
        showToast('请求失败: ' + error.message, 'error');
    }
}

// ==================== Topic 批量运维 ====================

/** 可参与批量操作的 Topic 复选框（内部 Topic 已禁用） */
function topicRowChecks() {
    return Array.from(document.querySelectorAll('#topicsTable tbody input.topic-row-check:not(:disabled)'));
}

function selectedTopicNames() {
    return topicRowChecks().filter(function (cb) { return cb.checked; }).map(function (cb) { return cb.value; });
}

function toggleAllTopics(checked) {
    topicRowChecks().forEach(function (cb) { cb.checked = checked; });
    updateTopicsBatchBar();
}

function updateTopicsBatchBar() {
    var checks = topicRowChecks();
    var selected = checks.filter(function (cb) { return cb.checked; });
    var bar = document.getElementById('topicsBatchBar');
    if (bar) bar.style.display = selected.length ? 'flex' : 'none';
    var cnt = document.getElementById('topicsSelectedCount');
    if (cnt) cnt.textContent = selected.length;
    var all = document.getElementById('topicsSelectAll');
    if (all) {
        all.checked = checks.length > 0 && selected.length === checks.length;
        all.indeterminate = selected.length > 0 && selected.length < checks.length;
    }
}

function clearTopicSelection() {
    topicRowChecks().forEach(function (cb) { cb.checked = false; });
    var all = document.getElementById('topicsSelectAll');
    if (all) { all.checked = false; all.indeterminate = false; }
    updateTopicsBatchBar();
}

/** 批量删除 Topic（逐个执行，返回明细） */
async function batchDeleteTopics() {
    var names = selectedTopicNames();
    if (!names.length) { showToast('请先选择 Topic', 'error'); return; }
    var preview = names.slice(0, 15).join('\n') + (names.length > 15 ? '\n...（共 ' + names.length + ' 个）' : '');
    if (!confirm('确定删除以下 ' + names.length + ' 个 Topic？\n\n' + preview + '\n\n此操作不可恢复，将删除 Topic 及其全部消息！')) return;
    try {
        showLoading();
        var res = await fetchWithTimeout('/api/kafka/' + encodeURIComponent(currentCluster) + '/topics/batch-delete', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ topics: names })
        }, 60000);
        var data = await res.json();
        hideLoading();
        if (!data.success) { showToast('批量删除失败: ' + (data.error || ''), 'error'); return; }
        var d = data.data || {};
        var failed = (d.results || []).filter(function (r) { return !r.success; });
        if (failed.length) {
            showToast('删除完成：成功 ' + d.successCount + ' 个，失败 ' + d.failCount + ' 个', 'error');
            alert('以下 Topic 删除失败：\n' + failed.map(function (r) { return r.topic + '：' + (r.message || '失败'); }).join('\n'));
        } else {
            showToast('成功删除 ' + d.successCount + ' 个 Topic', 'success');
        }
        loadTopics();
    } catch (e) {
        hideLoading();
        showToast('请求失败: ' + e.message, 'error');
    }
}

function openBatchPartitionModal() {
    var names = selectedTopicNames();
    if (!names.length) { showToast('请先选择 Topic', 'error'); return; }
    document.getElementById('batchPartitionTopicCount').textContent = names.length;
    document.getElementById('batchPartitionMode').value = 'INCREASE';
    document.getElementById('batchPartitionIncrease').value = 1;
    document.getElementById('batchPartitionTarget').value = 12;
    var wrap = document.getElementById('batchPartitionResultWrap');
    if (wrap) wrap.style.display = 'none';
    var body = document.getElementById('batchPartitionResultBody');
    if (body) body.innerHTML = '';
    onBatchPartitionModeChange();
    bootstrap.Modal.getOrCreateInstance(document.getElementById('batchPartitionModal')).show();
}

function onBatchPartitionModeChange() {
    var mode = (document.getElementById('batchPartitionMode') || {}).value;
    var inc = document.getElementById('batchPartitionIncreaseWrap');
    var tgt = document.getElementById('batchPartitionTargetWrap');
    if (inc) inc.style.display = mode === 'SET' ? 'none' : '';
    if (tgt) tgt.style.display = mode === 'SET' ? '' : 'none';
}

async function submitBatchPartitions() {
    var names = selectedTopicNames();
    if (!names.length) { showToast('请先选择 Topic', 'error'); return; }
    var mode = document.getElementById('batchPartitionMode').value;
    var payload = { topics: names, mode: mode };
    if (mode === 'SET') {
        payload.targetCount = parseInt(document.getElementById('batchPartitionTarget').value, 10) || 0;
        if (payload.targetCount <= 0) { showToast('请输入有效的目标分区数', 'error'); return; }
    } else {
        payload.increaseBy = parseInt(document.getElementById('batchPartitionIncrease').value, 10) || 0;
        if (payload.increaseBy <= 0) { showToast('请输入有效的增加分区数', 'error'); return; }
    }

    var btn = document.getElementById('batchPartitionExecBtn');
    if (btn) { btn.disabled = true; btn.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span>执行中...'; }
    try {
        var res = await fetchWithTimeout('/api/kafka/' + encodeURIComponent(currentCluster) + '/topics/partitions/batch', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(payload)
        }, 120000);
        var data = await res.json();
        if (!data.success) {
            showToast('批量扩分区失败: ' + (data.error || ''), 'error');
            return;
        }
        renderBatchPartitionResults(data.data || {});
        loadTopics();
    } catch (e) {
        showToast('请求失败: ' + e.message, 'error');
    } finally {
        if (btn) { btn.disabled = false; btn.innerHTML = '<i class="bi bi-distribute-vertical me-1"></i>执行'; }
    }
}

function renderBatchPartitionResults(d) {
    var wrap = document.getElementById('batchPartitionResultWrap');
    if (wrap) wrap.style.display = '';
    var summary = document.getElementById('batchPartitionSummary');
    if (summary) {
        summary.textContent = '成功 ' + (d.successCount || 0) + ' 个，失败 ' + (d.failCount || 0)
            + ' 个，跳过 ' + (d.skippedCount || 0) + ' 个';
    }
    var body = document.getElementById('batchPartitionResultBody');
    if (!body) return;
    var rows = d.results || [];
    if (!rows.length) { body.innerHTML = '<tr><td colspan="4" class="text-muted">无执行结果</td></tr>'; return; }
    body.innerHTML = rows.map(function (r) {
        var badge = r.success ? '<span class="badge badge-success">成功</span>'
            : (r.skipped ? '<span class="badge badge-secondary">跳过</span>' : '<span class="badge badge-danger">失败</span>');
        var range = (r.fromPartitions != null ? r.fromPartitions : '-') + ' → ' + (r.toPartitions != null ? r.toPartitions : '-');
        return '<tr><td>' + escapeHtml(r.topic || '-') + '</td>'
            + '<td>' + range + '</td>'
            + '<td>' + badge + '</td>'
            + '<td>' + escapeHtml(r.message || '') + '</td></tr>';
    }).join('');
}

// 查看Topic详情
async function viewTopicDetail(topicName) {
    try {
        const response = await fetchWithTimeout(`${API_BASE}/${currentCluster}/topics/${encodeURIComponent(topicName)}`);
        const data = await response.json();

        if (data.success) {
            const topic = data.data;
            let detailHtml = `
                <div class="p-3">
                    <div class="d-flex justify-content-between align-items-center mb-3">
                        <h4 class="mb-0"><i class="bi bi-collection me-2"></i>${escapeHtml(topic.name)}</h4>
                        ${topic.internal ? '<span class="badge badge-secondary">内部Topic</span>' : ''}
                    </div>

                    <div class="row mb-4">
                        <div class="col-md-4">
                            <div class="p-3 bg-light rounded">
                                <small class="text-muted">分区数</small>
                                <div class="mt-1 fw-bold fs-5">${topic.partitions ? topic.partitions.length : 0}</div>
                            </div>
                        </div>
                        <div class="col-md-4">
                            <div class="p-3 bg-light rounded">
                                <small class="text-muted">副本数</small>
                                <div class="mt-1 fw-bold fs-5">${topic.partitions && topic.partitions.length > 0 ? topic.partitions[0].replicas.length : 0}</div>
                            </div>
                        </div>
                        <div class="col-md-4">
                            <div class="p-3 bg-light rounded">
                                <small class="text-muted">消息总数</small>
                                <div class="mt-1 fw-bold fs-5">${calculateTotalMessages(topic.partitions)}</div>
                            </div>
                        </div>
                    </div>

                    <h5 class="mb-3"><i class="bi bi-list-ul me-1"></i>分区详情</h5>
            `;

            if (topic.partitions && topic.partitions.length > 0) {
                detailHtml += '<div class="table-responsive"><table class="table table-sm"><thead><tr>';
                detailHtml += '<th>分区</th><th>Leader</th><th>Replicas</th><th>ISR</th><th>起始Offset</th><th>结束Offset</th><th>消息数</th></tr></thead><tbody>';

                topic.partitions.forEach(partition => {
                    const messageCount = partition.latestOffset - partition.earliestOffset;
                    detailHtml += `<tr>
                        <td><strong>${partition.partition}</strong></td>
                        <td><span class="broker-id">${partition.leader}</span></td>
                        <td><small>${partition.replicas.join(', ')}</small></td>
                        <td><small>${partition.isr.join(', ')}</small></td>
                        <td>${formatNumber(partition.earliestOffset)}</td>
                        <td>${formatNumber(partition.latestOffset)}</td>
                        <td><span class="${messageCount > 0 ? 'text-primary' : 'text-muted'}">${formatNumber(messageCount)}</span></td>
                    </tr>`;
                });

                detailHtml += '</tbody></table></div>';
            } else {
                detailHtml += '<p class="text-muted">暂无分区信息</p>';
            }

            // 显示配置信息
            if (topic.configs && Object.keys(topic.configs).length > 0) {
                detailHtml += '<div class="d-flex justify-content-between align-items-center mt-4 mb-3">'
                    + '<h5 class="mb-0"><i class="bi bi-gear me-1"></i>配置信息</h5>'
                    + (can('topic:alter')
                        ? `<button class="btn btn-sm btn-outline-primary" data-action="editConfigFromDetail" data-name="${escapeHtml(topic.name)}"><i class="bi bi-sliders me-1"></i>编辑配置</button>`
                        : '')
                    + '</div>';
                detailHtml += '<div class="table-responsive"><table class="table table-sm"><thead><tr><th>配置项</th><th>值</th></tr></thead><tbody>';
                Object.entries(topic.configs).forEach(([key, value]) => {
                    detailHtml += `<tr><td><code>${escapeHtml(key)}</code></td><td><small>${escapeHtml(value || '-')}</small></td></tr>`;
                });
                detailHtml += '</tbody></table></div>';
            }

            detailHtml += '</div>';

            showDetailModal('Topic详情', detailHtml);
        } else {
            showToast('获取详情失败: ' + data.error, 'error');
        }
    } catch (error) {
        showToast('请求失败: ' + error.message, 'error');
    }
}

function calculateTotalMessages(partitions) {
    if (!partitions || partitions.length === 0) return 0;
    return partitions.reduce((sum, p) => sum + (p.latestOffset - p.earliestOffset), 0);
}

// 显示详情模态框：compat 加载后走 feedback 纯 DOM 实现，未加载时保留 legacy fallback
function showDetailModal(title, content, options) {
    if (window.kafkamonitor && typeof window.kafkamonitor.showDetailModal === 'function') {
        return window.kafkamonitor.showDetailModal(title, content, options);
    }
    const modalHtml = `
        <div class="modal fade" id="detailModal" tabindex="-1">
            <div class="modal-dialog modal-lg modal-dialog-scrollable">
                <div class="modal-content">
                    <div class="modal-header">
                        <h5 class="modal-title">${title}</h5>
                        <button type="button" class="btn-close" data-bs-dismiss="modal"></button>
                    </div>
                    <div class="modal-body">
                        ${content}
                    </div>
                    <div class="modal-footer">
                        <button type="button" class="btn btn-outline-secondary" data-bs-dismiss="modal">关闭</button>
                    </div>
                </div>
            </div>
        </div>
    `;

    const existingModal = document.getElementById('detailModal');
    if (existingModal) {
        existingModal.remove();
    }

    document.body.insertAdjacentHTML('beforeend', modalHtml);

    const modal = new bootstrap.Modal(document.getElementById('detailModal'));
    modal.show();

    document.getElementById('detailModal').addEventListener('hidden.bs.modal', function() {
        this.remove();
    });
}

// ==================== Topic 配置编辑（incrementalAlterConfigs） ====================
// 常用配置项：弹窗中置顶显示；批量模式仅展示这些
const TOPIC_COMMON_CONFIGS = [
    'retention.ms', 'retention.bytes', 'cleanup.policy', 'max.message.bytes',
    'min.insync.replicas', 'segment.bytes', 'segment.ms', 'compression.type',
    'delete.retention.ms', 'min.compaction.lag.ms'
];

let topicConfigState = { mode: 'single', topic: null, entries: [] };

/** 打开单个 Topic 的配置编辑弹窗 */
async function openTopicConfigModal(topicName) {
    topicConfigState = { mode: 'single', topic: topicName, entries: [] };
    document.getElementById('topicConfigBatchWrap').style.display = 'none';
    document.getElementById('topicConfigTitleSuffix').textContent = ' · ' + topicName;
    document.getElementById('topicConfigOnlyOverridden').checked = false;
    document.getElementById('topicConfigOnlyOverridden').closest('.form-check').style.display = '';
    document.getElementById('topicConfigBody').innerHTML = '<tr><td colspan="4" class="text-muted">加载中…</td></tr>';

    bootstrap.Modal.getOrCreateInstance(document.getElementById('topicConfigModal')).show();

    try {
        const res = await fetchWithTimeout(`${API_BASE}/${currentCluster}/topics/${encodeURIComponent(topicName)}/configs`);
        const data = await res.json();
        if (!data.success) {
            document.getElementById('topicConfigBody').innerHTML =
                `<tr><td colspan="4" class="text-danger">加载失败: ${escapeHtml(data.error || '')}</td></tr>`;
            return;
        }
        topicConfigState.entries = (data.data && data.data.entries) || [];
        renderTopicConfigRows(topicConfigState.entries, false);
    } catch (e) {
        document.getElementById('topicConfigBody').innerHTML =
            `<tr><td colspan="4" class="text-danger">请求失败: ${escapeHtml(e.message)}</td></tr>`;
    }
}

/** 打开批量配置弹窗（同一组配置应用到多个 Topic） */
function openTopicConfigBatchModal() {
    const topics = (topicsCache || []).filter(t => !t.internal);
    if (!topics.length) {
        showToast('没有可配置的 Topic', 'error');
        return;
    }
    topicConfigState = { mode: 'batch', topic: null, entries: [] };
    document.getElementById('topicConfigBatchWrap').style.display = '';
    document.getElementById('topicConfigTitleSuffix').textContent = ' · 批量';
    document.getElementById('topicConfigOnlyOverridden').checked = false;
    document.getElementById('topicConfigOnlyOverridden').closest('.form-check').style.display = 'none';
    document.getElementById('topicConfigBatchSelect').innerHTML = topics
        .map(t => `<option value="${escapeHtml(t.name)}">${escapeHtml(t.name)}</option>`).join('');

    renderTopicConfigRows(TOPIC_COMMON_CONFIGS.map(name => ({
        name, value: '', source: null, isDefault: null, isReadOnly: false, isSensitive: false
    })), true);

    bootstrap.Modal.getOrCreateInstance(document.getElementById('topicConfigModal')).show();
}

function renderTopicConfigRows(entries, batch) {
    const body = document.getElementById('topicConfigBody');
    if (!entries || !entries.length) {
        body.innerHTML = '<tr><td colspan="4" class="text-muted">没有可编辑的配置项</td></tr>';
        return;
    }
    const rank = name => {
        const i = TOPIC_COMMON_CONFIGS.indexOf(name);
        return i < 0 ? 999 : i;
    };
    const sorted = [...entries].sort((a, b) => rank(a.name) - rank(b.name) || a.name.localeCompare(b.name));
    body.innerHTML = sorted.map(e => topicConfigRowHtml(e, batch)).join('');
    filterTopicConfigRows();
}

function topicConfigRowHtml(e, batch) {
    const disabled = e.isReadOnly || e.isSensitive;
    const current = e.isSensitive ? '******' : (e.value === null || e.value === undefined || e.value === '' ? '-' : e.value);
    const overridden = (e.isDefault === false) ? '1' : '0';
    const inputValue = batch ? '' : (e.value === null || e.value === undefined ? '' : e.value);
    return `<tr data-name="${escapeHtml(e.name)}" data-original="${escapeHtml(e.value === null || e.value === undefined ? '' : String(e.value))}" data-overridden="${overridden}">
        <td><code>${escapeHtml(e.name)}</code></td>
        <td><small class="text-muted">${escapeHtml(String(current))}</small></td>
        <td><input type="text" class="form-control form-control-sm cfg-input" value="${escapeHtml(String(inputValue))}"
             ${disabled ? 'disabled' : ''} placeholder="${batch ? '不填=不修改' : '留空=恢复默认'}"></td>
        <td>${configSourceBadge(e.source, e.isDefault)}</td>
    </tr>`;
}

function configSourceBadge(source, isDefault) {
    if (source === 'DYNAMIC_TOPIC_CONFIG') return '<span class="badge badge-info">Topic 动态</span>';
    if (source === 'DYNAMIC_BROKER_CONFIG' || source === 'DYNAMIC_DEFAULT_BROKER_CONFIG') return '<span class="badge badge-secondary">Broker 动态</span>';
    if (source === 'STATIC_BROKER_CONFIG') return '<span class="badge badge-secondary">Broker 静态</span>';
    if (source === 'DEFAULT_CONFIG' || isDefault === true) return '<span class="badge badge-secondary">默认</span>';
    if (source === 'UNKNOWN' || !source) return '<span class="badge badge-secondary">-</span>';
    return `<span class="badge badge-secondary">${escapeHtml(source)}</span>`;
}

/** 「只看已覆盖（非默认）」筛选 */
function filterTopicConfigRows() {
    const toggle = document.getElementById('topicConfigOnlyOverridden');
    const only = Boolean(toggle && toggle.checked && topicConfigState.mode === 'single');
    document.querySelectorAll('#topicConfigBody tr[data-name]').forEach(tr => {
        tr.style.display = (!only || tr.dataset.overridden === '1') ? '' : 'none';
    });
}

/** 添加自定义配置项行 */
function addTopicConfigRow() {
    const nameEl = document.getElementById('topicConfigCustomName');
    const valueEl = document.getElementById('topicConfigCustomValue');
    const name = nameEl.value.trim();
    const value = valueEl.value.trim();
    if (!name) {
        showToast('请填写配置名', 'error');
        return;
    }
    const existing = document.querySelector(`#topicConfigBody tr[data-name="${name}"]`);
    if (existing) {
        const input = existing.querySelector('.cfg-input');
        if (input && !input.disabled) input.value = value;
        if (existing.dataset.overridden !== '1') existing.dataset.overridden = '0';
    } else {
        document.getElementById('topicConfigBody').insertAdjacentHTML('beforeend',
            topicConfigRowHtml({ name, value: '', source: null, isDefault: null, isReadOnly: false, isSensitive: false }, false));
        const input = document.querySelector(`#topicConfigBody tr[data-name="${name}"] .cfg-input`);
        if (input) input.value = value;
    }
    nameEl.value = '';
    valueEl.value = '';
}

/** 保存：只提交相对「当前值」有变化的配置项；值为空 => 恢复 Broker 默认 */
async function saveTopicConfig() {
    const configs = {};
    document.querySelectorAll('#topicConfigBody tr[data-name]').forEach(tr => {
        const input = tr.querySelector('.cfg-input');
        if (!input || input.disabled) return;
        const original = (tr.dataset.original || '').trim();
        const value = input.value.trim();
        if (value === original) return;
        configs[tr.dataset.name] = value;
    });

    let topics;
    if (topicConfigState.mode === 'batch') {
        topics = Array.from(document.getElementById('topicConfigBatchSelect').selectedOptions).map(o => o.value);
        if (!topics.length) {
            showToast('请选择目标 Topic', 'error');
            return;
        }
    } else {
        topics = [topicConfigState.topic];
    }

    if (Object.keys(configs).length === 0) {
        showToast('没有修改任何配置项', 'info');
        return;
    }

    const btn = document.getElementById('topicConfigSaveBtn');
    if (btn) btn.disabled = true;
    try {
        const res = await fetchWithTimeout(`${API_BASE}/${currentCluster}/topics/configs`, {
            method: 'PUT',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ topics, configs })
        });
        const data = await res.json();
        if (data.success) {
            showToast(data.message || `已更新 ${data.data} 个 Topic 的配置`, 'success');
            const modal = bootstrap.Modal.getInstance(document.getElementById('topicConfigModal'));
            if (modal) modal.hide();
            loadTopics();
        } else {
            showToast('保存失败: ' + (data.error || ''), 'error');
        }
    } catch (e) {
        showToast('请求失败: ' + e.message, 'error');
    } finally {
        if (btn) btn.disabled = false;
    }
}

/** 从 Topic 详情弹窗跳到配置编辑 */
function editConfigFromDetail(topicName) {
    const detail = document.getElementById('detailModal');
    const modal = detail && bootstrap.Modal.getInstance(detail);
    if (modal) {
        detail.addEventListener('hidden.bs.modal', () => openTopicConfigModal(topicName), { once: true });
        modal.hide();
    } else {
        openTopicConfigModal(topicName);
    }
}

// 创建Topic - 修复版
async function createTopic() {
    const name = document.getElementById('newTopicName').value.trim();
    const partitions = parseInt(document.getElementById('newTopicPartitions').value) || 1;
    const replicationFactor = parseInt(document.getElementById('newTopicReplicationFactor').value) || 1;

    if (!name) {
        showToast('请输入Topic名称', 'error');
        return;
    }

    // 验证Topic名称格式
    const validPattern = /^[a-zA-Z0-9._-]+$/;
    if (!validPattern.test(name)) {
        showToast('Topic名称只能包含字母、数字、点、下划线和连字符', 'error');
        return;
    }

    if (partitions < 1) {
        showToast('分区数必须大于0', 'error');
        return;
    }

    if (replicationFactor < 1) {
        showToast('副本数必须大于0', 'error');
        return;
    }

    try {
        showLoading();
        const response = await fetch(`${API_BASE}/${currentCluster}/topics`, {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json'
            },
            body: JSON.stringify({
                name: name,
                partitions: partitions,
                replicationFactor: replicationFactor
            })
        });

        const data = await response.json();

        if (data.success) {
            showToast(`Topic "${name}" 创建成功!`, 'success');
            bootstrap.Modal.getInstance(document.getElementById('createTopicModal')).hide();
            document.getElementById('newTopicName').value = '';
            document.getElementById('newTopicPartitions').value = '1';
            document.getElementById('newTopicReplicationFactor').value = '1';
            loadTopics(); // 刷新列表
        } else {
            showToast('创建失败: ' + data.error, 'error');
        }
        hideLoading();
    } catch (error) {
        console.error('[loadClusterConfigs] 错误堆栈:', error.stack);
        hideLoading();
        showToast('请求失败: ' + error.message, 'error');
    }
}

// 当前正在运维的 Topic（分区/截断/重分配/选举共用）
let currentTopicOps = { name: '', partitionCount: 0 };
// 截断消息：当前 Topic 的分区明细 / 最近一次预览结果
let truncatePartitionList = [];
// 副本重分配：当前 Topic 的分区明细
let reassignPartitionList = [];

// 打开「分区运维」模态框
function openPartitionModal(topicName, currentCount) {
    const current = parseInt(currentCount) || 0;
    currentTopicOps = { name: topicName, partitionCount: current };
    document.getElementById('partitionTopicName').value = topicName;
    document.getElementById('partitionCurrentCount').value = current;
    const input = document.getElementById('partitionNewCount');
    input.value = current + 1;
    input.min = current + 1;
    bootstrap.Modal.getOrCreateInstance(document.getElementById('partitionModal')).show();
}

// 修改（增加）Topic 分区数
async function updateTopicPartitions() {
    const topicName = document.getElementById('partitionTopicName').value;
    const currentCount = parseInt(document.getElementById('partitionCurrentCount').value) || 0;
    const newCount = parseInt(document.getElementById('partitionNewCount').value);

    if (!topicName) {
        showToast('未选择Topic', 'error');
        return;
    }
    if (isNaN(newCount) || newCount < 1) {
        showToast('请输入有效的分区数', 'error');
        return;
    }
    if (newCount === currentCount) {
        showToast('新分区数与当前分区数相同，无需修改', 'error');
        return;
    }
    if (newCount < currentCount) {
        showToast('Kafka 仅支持增加分区，新分区数不能小于当前值 ' + currentCount, 'error');
        return;
    }
    if (!confirm(`确定将 Topic "${topicName}" 的分区数从 ${currentCount} 增加为 ${newCount} 吗？\n\n注意：含 Key 的消息分区归属会发生变化。`)) {
        return;
    }

    try {
        showLoading();
        const response = await fetch(`${API_BASE}/${currentCluster}/topics/${encodeURIComponent(topicName)}/partitions`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ partitionCount: newCount })
        });
        const data = await response.json();
        hideLoading();

        if (data.success) {
            showToast(`Topic "${topicName}" 分区数已增加为 ${newCount}`, 'success');
            const modal = bootstrap.Modal.getInstance(document.getElementById('partitionModal'));
            if (modal) modal.hide();
            loadTopics(); // 刷新列表
        } else {
            showToast('修改分区数失败: ' + data.error, 'error');
        }
    } catch (error) {
        hideLoading();
        showToast('请求失败: ' + error.message, 'error');
    }
}

// ==================== Topic 运维：截断消息 / 副本重分配 / Leader 选举 ====================

/** datetime-local 输入值 */
function toLocalDatetimeValue(date) {
    const p = n => String(n).padStart(2, '0');
    return date.getFullYear() + '-' + p(date.getMonth() + 1) + '-' + p(date.getDate())
        + 'T' + p(date.getHours()) + ':' + p(date.getMinutes());
}

/** 拉取 Topic 分区明细（分区 / Leader / 副本 / 位点范围） */
async function fetchTopicPartitionList(topicName) {
    const res = await fetchWithTimeout(`${API_BASE}/${currentCluster}/topics/${encodeURIComponent(topicName)}`);
    const data = await res.json();
    if (!data.success) throw new Error(data.error || '加载 Topic 详情失败');
    return (data.data && data.data.partitions) || [];
}

/** 关闭「分区运维」框并打开子弹窗 */
function openOpsModal(fromId, toId, onShown) {
    const from = bootstrap.Modal.getInstance(document.getElementById(fromId));
    if (from) from.hide();
    bootstrap.Modal.getOrCreateInstance(document.getElementById(toId)).show();
    if (typeof onShown === 'function') onShown();
}

// ---------- 截断消息（deleteRecords） ----------

function openTruncateModal() {
    openOpsModal('partitionModal', 'truncateModal', async function () {
        document.getElementById('truncateTopicName').textContent = currentTopicOps.name;
        document.getElementById('truncateMode').value = 'KEEP_LAST_N';
        onTruncateModeChange();
        document.getElementById('truncateExecBtn').disabled = true;
        const body = document.getElementById('truncateBody');
        body.innerHTML = '<tr><td colspan="7" class="text-center text-muted py-3">加载中...</td></tr>';
        try {
            truncatePartitionList = await fetchTopicPartitionList(currentTopicOps.name);
            renderTruncateTable(null);
        } catch (e) {
            body.innerHTML = '<tr><td colspan="7" class="text-center text-danger py-3">' + escapeHtml(e.message) + '</td></tr>';
        }
    });
}

function onTruncateModeChange() {
    const mode = document.getElementById('truncateMode').value;
    document.getElementById('truncateNumericWrap').style.display = (mode === 'KEEP_LAST_N') ? '' : 'none';
    document.getElementById('truncateTimeWrap').style.display = (mode === 'TIMESTAMP') ? '' : 'none';
    if (mode === 'TIMESTAMP' && !document.getElementById('truncateTime').value) {
        document.getElementById('truncateTime').value = toLocalDatetimeValue(new Date());
    }
    document.getElementById('truncateExecBtn').disabled = true;
    if (truncatePartitionList.length) renderTruncateTable(null);
}

/** 渲染分区表；preview 为预览结果（null 表示仅展示当前位点范围） */
function renderTruncateTable(preview) {
    const mode = document.getElementById('truncateMode').value;
    const previewMap = {};
    if (preview && preview.rows) preview.rows.forEach(r => { previewMap[r.partition] = r; });

    document.getElementById('truncateBody').innerHTML = truncatePartitionList.map(function (p) {
        const pv = previewMap[p.partition];
        let targetCell;
        if (mode === 'OFFSET') {
            const val = pv && pv.targetOffset != null ? pv.targetOffset : (p.earliestOffset || 0);
            targetCell = '<input type="number" class="form-control form-control-sm" style="width:130px;" ' +
                'id="truncateOff_' + p.partition + '" value="' + val + '">';
        } else {
            targetCell = (pv && pv.targetOffset != null) ? formatNumber(pv.targetOffset) : '-';
        }
        return '<tr>' +
            '<td>P' + p.partition + '</td>' +
            '<td>' + (p.leader >= 0 ? p.leader : '<span class="lag-warning">-</span>') + '</td>' +
            '<td>' + formatNumber(p.earliestOffset || 0) + '</td>' +
            '<td>' + formatNumber(p.latestOffset || 0) + '</td>' +
            '<td>' + targetCell + '</td>' +
            '<td>' + (pv ? formatNumber(pv.willDelete || 0) : '-') + '</td>' +
            '<td class="text-muted" style="font-size:11px;">' + (pv && pv.note ? escapeHtml(pv.note) : '') + '</td>' +
            '</tr>';
    }).join('');
}

function buildTruncatePayload() {
    const mode = document.getElementById('truncateMode').value;
    if (mode === 'KEEP_LAST_N') {
        const n = parseInt(document.getElementById('truncateKeepN').value);
        if (!n || n < 1) { showToast('请输入有效的保留条数', 'error'); return null; }
        return { keepLastN: n };
    }
    if (mode === 'TIMESTAMP') {
        const v = document.getElementById('truncateTime').value;
        if (!v) { showToast('请选择时间点', 'error'); return null; }
        return { mode: 'TIMESTAMP', timestamp: new Date(v).getTime() };
    }
    const partitions = truncatePartitionList.map(function (p) {
        const el = document.getElementById('truncateOff_' + p.partition);
        return el ? { partition: p.partition, offset: parseInt(el.value) || 0 } : null;
    }).filter(Boolean);
    return { mode: 'OFFSET', partitions: partitions };
}

async function previewTruncate() {
    const payload = buildTruncatePayload();
    if (!payload) return;
    try {
        showLoading();
        const res = await fetch(`${API_BASE}/${currentCluster}/topics/${encodeURIComponent(currentTopicOps.name)}/delete-records?preview=true`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(payload)
        });
        const data = await res.json();
        hideLoading();
        if (!data.success) { showToast('预览失败: ' + data.error, 'error'); return; }
        const d = data.data || {};
        document.getElementById('truncateExecBtn').disabled = !((d.totalWillDelete || 0) > 0);
        if (payload.mode === 'OFFSET') {
            // 逐分区填了位点，直接按返回值重画（保留输入框与对应目标值）
            renderTruncateTable({
                rows: (d.rows || []).map(function (r) { return { partition: r.partition, targetOffset: r.targetOffset, willDelete: r.willDelete, note: r.note }; })
            });
        } else {
            renderTruncateTable(d);
        }
        showToast('预览完成：将删除约 ' + formatNumber(d.totalWillDelete || 0) + ' 条消息', 'info');
    } catch (e) {
        hideLoading();
        showToast('请求失败: ' + e.message, 'error');
    }
}

async function executeTruncate() {
    if (!confirm('确定要截断 Topic「' + currentTopicOps.name + '」的消息吗？\n\n此操作不可恢复：会推进分区起始位点，并在所有副本上删除历史数据。')) return;
    const payload = buildTruncatePayload();
    if (!payload) return;
    try {
        showLoading();
        const res = await fetch(`${API_BASE}/${currentCluster}/topics/${encodeURIComponent(currentTopicOps.name)}/delete-records`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(payload)
        });
        const data = await res.json();
        hideLoading();
        if (data.success) {
            showToast(data.message || '截断完成', 'success');
            const modal = bootstrap.Modal.getInstance(document.getElementById('truncateModal'));
            if (modal) modal.hide();
            loadTopics();
        } else {
            showToast('截断失败: ' + data.error, 'error');
        }
    } catch (e) {
        hideLoading();
        showToast('请求失败: ' + e.message, 'error');
    }
}

// ---------- 副本重分配 ----------

function openReassignModal() {
    openOpsModal('partitionModal', 'reassignModal', async function () {
        document.getElementById('reassignTopicName').textContent = currentTopicOps.name;
        document.getElementById('reassignScope').value = 'TOPIC';
        document.getElementById('reassignMode').value = 'BALANCE';
        onReassignModeChange();
        document.getElementById('reassignPreviewWrap').style.display = 'none';
        document.getElementById('reassignExecBtn').disabled = true;
        document.getElementById('reassignResult').innerHTML = '<span class="text-muted">加载中...</span>';
        try {
            reassignPartitionList = await fetchTopicPartitionList(currentTopicOps.name);
            document.getElementById('reassignManual').value = reassignPartitionList
                .map(p => p.partition + ': ' + (p.replicas || []).join(',')).join('\n');
        } catch (e) {
            showToast('加载分区信息失败: ' + e.message, 'error');
        }
        loadReassignProgress();
    });
}

function onReassignModeChange() {
    const mode = document.getElementById('reassignMode').value;
    document.getElementById('reassignManualWrap').style.display = (mode === 'MANUAL') ? '' : 'none';
    document.getElementById('reassignPreviewWrap').style.display = 'none';
    document.getElementById('reassignExecBtn').disabled = true;
}

function buildReassignPayload() {
    const mode = document.getElementById('reassignMode').value;
    if (mode === 'MANUAL') {
        const text = document.getElementById('reassignManual').value || '';
        const parts = [];
        let bad = null;
        text.split('\n').forEach(function (line) {
            const s = line.trim();
            if (!s || bad) return;
            const m = s.match(/^(\d+)\s*[:=]\s*([\d,\s]+)$/);
            if (!m) { bad = s; return; }
            const replicas = m[2].split(',').map(x => parseInt(x.trim())).filter(x => !isNaN(x));
            if (!replicas.length) { bad = s; return; }
            parts.push({ partition: parseInt(m[1]), replicas: replicas });
        });
        if (bad) { showToast('无法解析行「' + bad + '」，格式应为 分区号: 副本1,副本2', 'error'); return null; }
        if (!parts.length) { showToast('请至少填写一个分区的目标副本列表', 'error'); return null; }
        const assignments = {};
        assignments[currentTopicOps.name] = parts;
        return { mode: 'MANUAL', assignments: assignments };
    }
    const scope = document.getElementById('reassignScope').value;
    return { mode: 'BALANCE', topics: scope === 'CLUSTER' ? [] : [currentTopicOps.name] };
}

async function previewReassign() {
    const payload = buildReassignPayload();
    if (!payload) return;
    try {
        showLoading();
        const res = await fetch(`${API_BASE}/${currentCluster}/partitions/reassign?preview=true`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(payload)
        });
        const data = await res.json();
        hideLoading();
        if (!data.success) { showToast('方案生成失败: ' + data.error, 'error'); return; }
        const d = data.data || {};
        document.getElementById('reassignPreviewWrap').style.display = '';
        document.getElementById('reassignPreviewBody').innerHTML = (d.rows || []).map(function (r) {
            return '<tr>' +
                '<td>' + escapeHtml(r.topic) + '</td>' +
                '<td>P' + r.partition + '</td>' +
                '<td>' + escapeHtml((r.currentReplicas || []).join(',')) + '</td>' +
                '<td><strong>' + escapeHtml((r.newReplicas || []).join(',')) + '</strong></td>' +
                '</tr>';
        }).join('') || '<tr><td colspan="4" class="text-center text-muted py-3">副本分布已均衡，无需调整</td></tr>';
        document.getElementById('reassignExecBtn').disabled = !((d.changedCount || 0) > 0);
        showToast('需调整 ' + (d.changedCount || 0) + ' 个分区（跳过进行中 ' + (d.skippedCount || 0) + ' 个）', 'info');
    } catch (e) {
        hideLoading();
        showToast('请求失败: ' + e.message, 'error');
    }
}

async function executeReassign() {
    if (!confirm('确定要执行副本重分配吗？\n\n重分配会在集群内迁移分区副本，过程中会占用网络与磁盘 IO，可能影响读写性能。')) return;
    const payload = buildReassignPayload();
    if (!payload) return;
    try {
        showLoading();
        const res = await fetch(`${API_BASE}/${currentCluster}/partitions/reassign`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(payload)
        });
        const data = await res.json();
        hideLoading();
        if (data.success) {
            showToast(data.message || '已提交重分配任务', 'success');
            loadReassignProgress();
        } else {
            showToast('重分配失败: ' + data.error, 'error');
        }
    } catch (e) {
        hideLoading();
        showToast('请求失败: ' + e.message, 'error');
    }
}

/** 进行中的重分配任务 */
async function loadReassignProgress() {
    const box = document.getElementById('reassignResult');
    if (!box) return;
    try {
        const res = await fetchWithTimeout(`${API_BASE}/${currentCluster}/partitions/reassignments`);
        const data = await res.json();
        if (!data.success) { box.innerHTML = '<span class="text-danger">' + escapeHtml(data.error || '') + '</span>'; return; }
        const rows = data.data || [];
        if (!rows.length) { box.innerHTML = '<span class="text-muted">当前没有进行中的重分配任务</span>'; return; }
        box.innerHTML = '进行中 ' + rows.length + ' 个分区：' + rows.slice(0, 20).map(function (r) {
            const moving = (r.addingReplicas || []).concat(r.removingReplicas || []);
            return '<span class="badge badge-info me-1">' + escapeHtml(r.topic) + '-P' + r.partition +
                (moving.length ? '（迁移 ' + escapeHtml(moving.join(',')) + '）' : '') + '</span>';
        }).join('') + (rows.length > 20 ? ' …' : '');
    } catch (e) {
        box.innerHTML = '<span class="text-danger">' + escapeHtml(e.message) + '</span>';
    }
}

// ---------- Leader 选举 ----------

function openElectLeadersModal() {
    openOpsModal('partitionModal', 'electLeadersModal', function () {
        document.getElementById('electTopicName').textContent = currentTopicOps.name;
        document.getElementById('electType').value = 'PREFERRED';
        document.getElementById('electScope').value = 'TOPIC';
        onElectScopeChange();
        const lines = [];
        for (let i = 0; i < (currentTopicOps.partitionCount || 0); i++) lines.push(String(i));
        document.getElementById('electCustom').value = lines.join('\n');
    });
}

function onElectScopeChange() {
    const scope = document.getElementById('electScope').value;
    document.getElementById('electCustomWrap').style.display = (scope === 'CUSTOM') ? '' : 'none';
    const typeSel = document.getElementById('electType');
    // 全集群不支持强制选举（Kafka 要求 UNCLEAN 必须指定分区）
    document.getElementById('electClusterHint').style.display = (scope === 'CLUSTER') ? '' : 'none';
    if (scope === 'CLUSTER' && typeSel.value === 'UNCLEAN') {
        typeSel.value = 'PREFERRED';
    }
    onElectTypeChange();
}

function onElectTypeChange() {
    const unclean = document.getElementById('electType').value === 'UNCLEAN';
    document.getElementById('electUncleanHint').style.display = unclean ? '' : 'none';
}

function buildElectPayload() {
    const type = document.getElementById('electType').value;
    const scope = document.getElementById('electScope').value;
    if (scope === 'CLUSTER') {
        if (type === 'UNCLEAN') { showToast('强制选举必须指定分区，不能作用于全集群', 'error'); return null; }
        return { electionType: type, partitions: [] };
    }
    let list = [];
    if (scope === 'TOPIC') {
        for (let i = 0; i < (currentTopicOps.partitionCount || 0); i++) {
            list.push({ topic: currentTopicOps.name, partition: i });
        }
    } else {
        (document.getElementById('electCustom').value || '').split('\n').forEach(function (line) {
            const s = line.trim();
            if (!s) return;
            const idx = s.lastIndexOf(':');
            const topic = idx > 0 ? s.substring(0, idx) : currentTopicOps.name;
            const p = parseInt(idx > 0 ? s.substring(idx + 1) : s);
            if (!isNaN(p)) list.push({ topic: topic, partition: p });
        });
    }
    if (!list.length) { showToast('没有可选举的分区', 'error'); return null; }
    return { electionType: type, partitions: list };
}

async function executeElectLeaders() {
    const payload = buildElectPayload();
    if (!payload) return;
    if (payload.electionType === 'UNCLEAN' &&
        !confirm('强制选举（UNCLEAN）在首选副本不在 ISR 时会强制切换 Leader，可能造成数据丢失。确定继续吗？')) {
        return;
    }
    try {
        showLoading();
        const res = await fetch(`${API_BASE}/${currentCluster}/partitions/elect-leaders`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(payload)
        });
        const data = await res.json();
        hideLoading();
        if (data.success) {
            showToast(data.message || '已发起 Leader 选举', 'success');
            const modal = bootstrap.Modal.getInstance(document.getElementById('electLeadersModal'));
            if (modal) modal.hide();
        } else {
            showToast('选举失败: ' + data.error, 'error');
        }
    } catch (e) {
        hideLoading();
        showToast('请求失败: ' + e.message, 'error');
    }
}

// 删除Topic
async function deleteTopic(topicName) {
    if (!await confirmAction(`确定要删除Topic "${topicName}" 吗?\n\n此操作不可恢复！`, {
        title: '删除确认', confirmText: '确认删除', level: 'danger'
    })) {
        return;
    }

    try {
        showLoading();
        const response = await fetch(`${API_BASE}/${currentCluster}/topics/${encodeURIComponent(topicName)}`, {
            method: 'DELETE'
        });

        const data = await response.json();

        if (data.success) {
            showToast(`Topic "${topicName}" 删除成功`, 'success');
            loadTopics(); // 刷新列表
        } else {
            showToast('删除失败: ' + data.error, 'error');
        }
        hideLoading();
    } catch (error) {
        console.error('[loadClusterConfigs] 错误堆栈:', error.stack);
        hideLoading();
        showToast('请求失败: ' + error.message, 'error');
    }
}

// 加载消费者组
async function loadConsumerGroups() {
    try {
        await ensureClustersLoaded();
        if (!hasEnabledClusters()) {
            showNoEnabledClusters('#consumerGroupsTable tbody', 4);
            return;
        }
        showLoading();
        const response = await fetchWithTimeout(`${API_BASE}/${currentCluster}/consumer-groups`);
        const data = await response.json();

        if (data.success) {
            const tbody = document.querySelector('#consumerGroupsTable tbody');
            tbody.innerHTML = '';

            if (!data.data || data.data.length === 0) {
                tbody.innerHTML = `
                    <tr>
                        <td colspan="4" class="text-center py-5">
                            <div class="empty-state">
                                <i class="bi bi-people"></i>
                                <h5>暂无消费者组</h5>
                                <p class="text-muted">当前集群没有消费者组</p>
                            </div>
                        </td>
                    </tr>
                `;
                hideLoading();
                return;
            }

            // 成员数已由列表接口一次批量返回，直接渲染全部行（不再逐组请求详情，消除 N+1）
            data.data.forEach(group => {
                const memberCount = (group.memberCount != null) ? group.memberCount : 0;

                const row = tbody.insertRow();
                row.setAttribute('data-group-id', escapeHtml(group.groupId));
                row.innerHTML = `
                    <td><span class="group-id">${escapeHtml(group.groupId)}</span></td>
                    <td><span class="badge badge-${getStateColor(group.state)}">${group.state}</span></td>
                    <td>${memberCount}</td>
                    <td>
                        <div class="action-buttons">
                            <button class="btn-warning-action" data-action="viewGroupStats" data-group-id="${escapeHtml(group.groupId)}">
                                <i class="bi bi-bar-chart"></i> 统计
                            </button>
                            <button class="btn-toggle-detail" data-action="toggleConsumerGroupDetail" data-group-id="${escapeHtml(group.groupId)}">
                                <span class="toggle-icon">▶</span> 详情
                            </button>
                            <button class="btn-info-action" data-action="openResetOffsetModal" data-group-id="${escapeHtml(group.groupId)}">
                                <i class="bi bi-arrow-counterclockwise"></i> 重置位点
                            </button>
                            <button class="btn-danger-action" data-action="deleteConsumerGroup" data-group-id="${escapeHtml(group.groupId)}">
                                <i class="bi bi-trash"></i> 删除
                            </button>
                        </div>
                    </td>
                `;
                // 可展开的详情行（点击「详情」时按需加载）
                const detailRow = tbody.insertRow();
                detailRow.className = 'detail-row';
                detailRow.id = 'detail-' + escapeHtml(group.groupId).replace(/[^a-zA-Z0-9_-]/g, '_');
                detailRow.innerHTML = '<td colspan="4" class="detail-cell"><div class="detail-inner"><div class="text-center py-3 text-muted">展开查看详情</div></div></td>';
            });
        } else {
            showToast('加载失败: ' + data.error, 'error');
        }
        hideLoading();
    } catch (error) {
        console.error('[loadClusterConfigs] 错误堆栈:', error.stack);
        hideLoading();
        showToast('请求失败: ' + error.message, 'error');
    }
}

function getStateColor(state) {
    const colors = {
        'Stable': 'success',
        'Empty': 'secondary',
        'PreparingRebalance': 'warning',
        'CompletingRebalance': 'info',
        'Dead': 'danger',
        'UNKNOWN': 'secondary'
    };
    return colors[state] || 'secondary';
}

// ==================== 消费位点重置 / 删除消费者组 ====================

/** 打开「重置消费位点」弹窗（预填该组已提交位点的 Topic 列表） */
async function openResetOffsetModal(groupId) {
    document.getElementById('resetGroupId').value = groupId;
    document.getElementById('resetMode').value = 'LATEST';
    document.getElementById('resetTopics').innerHTML = '';
    document.getElementById('resetPreviewWrap').style.display = 'none';
    document.getElementById('resetExecBtn').disabled = true;
    onResetModeChange();
    bootstrap.Modal.getOrCreateInstance(document.getElementById('resetOffsetModal')).show();

    try {
        const res = await fetchWithTimeout(`${API_BASE}/${currentCluster}/consumer-groups/${encodeURIComponent(groupId)}`);
        const data = await res.json();
        if (!data.success) { showToast('加载消费组位点失败: ' + data.error, 'error'); return; }
        const topics = Array.from(new Set(((data.data && data.data.offsets) || []).map(o => o.topic))).sort();
        const sel = document.getElementById('resetTopics');
        sel.innerHTML = topics.length
            ? topics.map(t => '<option value="' + escapeHtml(t) + '">' + escapeHtml(t) + '</option>').join('')
            : '<option disabled>该组没有已提交位点</option>';
    } catch (e) {
        showToast('加载消费组位点失败: ' + e.message, 'error');
    }
}

/** 重置方式联动（数值输入 / 时间选择） */
function onResetModeChange() {
    const mode = document.getElementById('resetMode').value;
    const wrap = document.getElementById('resetValueWrap');
    const num = document.getElementById('resetValueNumber');
    const time = document.getElementById('resetValueTime');
    const label = document.getElementById('resetValueLabel');
    document.getElementById('resetExecBtn').disabled = true;
    if (mode === 'OFFSET') {
        wrap.style.display = '';
        num.style.display = '';
        time.style.display = 'none';
        label.textContent = '目标 offset';
    } else if (mode === 'TIMESTAMP') {
        wrap.style.display = '';
        num.style.display = 'none';
        time.style.display = '';
        label.textContent = '时间点（该时间之后的消息开始消费）';
        if (!time.value) time.value = toLocalDatetimeValue(new Date(Date.now() - 3600 * 1000));
    } else {
        wrap.style.display = 'none';
    }
}

/** 组装位点重置请求体 */
function buildResetPayload() {
    const mode = document.getElementById('resetMode').value;
    const selected = document.getElementById('resetTopics').selectedOptions || [];
    const topics = Array.from(selected).map(o => o.value).filter(v => v && v !== 'undefined');
    const payload = { mode: mode, topics: topics };
    if (mode === 'OFFSET') {
        payload.offset = parseInt(document.getElementById('resetValueNumber').value) || 0;
    } else if (mode === 'TIMESTAMP') {
        const v = document.getElementById('resetValueTime').value;
        if (!v) { showToast('请选择时间点', 'error'); return null; }
        payload.timestamp = new Date(v).getTime();
    }
    return payload;
}

async function previewResetOffsets() {
    const groupId = document.getElementById('resetGroupId').value;
    const payload = buildResetPayload();
    if (!payload) return;
    try {
        showLoading();
        const res = await fetch(`${API_BASE}/${currentCluster}/consumer-groups/${encodeURIComponent(groupId)}/offsets/reset?preview=true`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(payload)
        });
        const data = await res.json();
        hideLoading();
        if (!data.success) { showToast('预览失败: ' + data.error, 'error'); return; }
        const d = data.data || {};
        const rows = d.rows || [];
        document.getElementById('resetPreviewWrap').style.display = '';
        document.getElementById('resetPreviewSummary').textContent =
            '共 ' + rows.length + ' 个分区 · 重置后总 Lag ≈ ' + formatNumber(d.totalNewLag || 0);
        document.getElementById('resetPreviewBody').innerHTML = rows.map(function (r) {
            return '<tr>' +
                '<td>' + escapeHtml(r.topic) + '</td>' +
                '<td>P' + r.partition + '</td>' +
                '<td>' + formatNumber(r.currentOffset) + '</td>' +
                '<td><strong>' + formatNumber(r.targetOffset) + '</strong>' +
                    (r.note ? ' <span class="text-muted" style="font-size:11px;">(' + escapeHtml(r.note) + ')</span>' : '') + '</td>' +
                '<td>' + formatNumber(r.logEndOffset) + '</td>' +
                '<td' + (r.currentLag > 0 ? ' class="lag-warning"' : '') + '>' + formatNumber(r.currentLag) + '</td>' +
                '<td' + (r.newLag > 0 ? ' class="lag-warning"' : '') + '>' + formatNumber(r.newLag) + '</td>' +
                '</tr>';
        }).join('');
        document.getElementById('resetExecBtn').disabled = rows.length === 0;
    } catch (e) {
        hideLoading();
        showToast('请求失败: ' + e.message, 'error');
    }
}

async function executeResetOffsets() {
    const groupId = document.getElementById('resetGroupId').value;
    if (!confirm('确定要重置消费组「' + groupId + '」的位点吗？\n\n请确保已停止该组的所有消费者实例，重置后消费者将从新位点开始消费。')) return;
    const payload = buildResetPayload();
    if (!payload) return;
    try {
        showLoading();
        const res = await fetch(`${API_BASE}/${currentCluster}/consumer-groups/${encodeURIComponent(groupId)}/offsets/reset`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(payload)
        });
        const data = await res.json();
        hideLoading();
        if (data.success) {
            showToast(data.message || '位点已重置', 'success');
            const modal = bootstrap.Modal.getInstance(document.getElementById('resetOffsetModal'));
            if (modal) modal.hide();
        } else {
            showToast('重置失败: ' + data.error, 'error');
        }
    } catch (e) {
        hideLoading();
        showToast('请求失败: ' + e.message, 'error');
    }
}

/** 删除消费者组（仅允许删除无活跃成员的组） */
async function deleteConsumerGroup(groupId) {
    if (!confirm('确定要删除消费者组「' + groupId + '」吗？\n\n仅当该组没有活跃成员时才能删除；删除后该组提交的位点信息会丢失。')) return;
    try {
        showLoading();
        const res = await fetch(`${API_BASE}/${currentCluster}/consumer-groups/${encodeURIComponent(groupId)}`, {
            method: 'DELETE'
        });
        const data = await res.json();
        hideLoading();
        if (data.success) {
            showToast('消费者组已删除', 'success');
            loadConsumerGroups();
        } else {
            showToast('删除失败: ' + data.error, 'error');
        }
    } catch (e) {
        hideLoading();
        showToast('请求失败: ' + e.message, 'error');
    }
}

// 切换消费者组详情展开/折叠
async function toggleConsumerGroupDetail(button, groupId) {
    const safeId = groupId.replace(/[^a-zA-Z0-9_-]/g, '_');
    const detailRow = document.getElementById('detail-' + safeId);

    if (!detailRow) return;

    const isExpanded = detailRow.classList.contains('expanded');

    if (isExpanded) {
        // 折叠
        detailRow.classList.remove('expanded');
        button.classList.remove('expanded');
        button.querySelector('.toggle-icon').textContent = '▶';
        return;
    }

    // 展开
    const innerDiv = detailRow.querySelector('.detail-inner');

    // 如果还没加载过数据，先加载
    if (!detailRow.hasAttribute('data-loaded')) {
        innerDiv.innerHTML = '<div class="text-center py-3 text-muted"><div class="spinner-border spinner-border-sm me-2"></div>加载中...</div>';
        detailRow.classList.add('expanded');
        button.classList.add('expanded');
        button.querySelector('.toggle-icon').textContent = '▼';

        try {
            const response = await fetchWithTimeout(`${API_BASE}/${currentCluster}/consumer-groups/${encodeURIComponent(groupId)}`);
            const data = await response.json();

            if (data.success) {
                const group = data.data;
                innerDiv.innerHTML = buildConsumerGroupDetailHtml(groupId, group);
                detailRow.setAttribute('data-loaded', 'true');
            } else {
                innerDiv.innerHTML = '<div class="text-center py-3 text-danger">获取详情失败: ' + escapeHtml(data.error || '未知错误') + '</div>';
                detailRow.setAttribute('data-loaded', 'true');
            }
        } catch (error) {
            innerDiv.innerHTML = '<div class="text-center py-3 text-danger">请求失败: ' + escapeHtml(error.message) + '</div>';
            detailRow.setAttribute('data-loaded', 'true');
        }
    } else {
        detailRow.classList.add('expanded');
        button.classList.add('expanded');
        button.querySelector('.toggle-icon').textContent = '▼';
    }
}

// 构建消费者组详情HTML（行内展示）
function buildConsumerGroupDetailHtml(groupId, group) {
    let html = '';

    // 元数据
    html += '<div class="detail-meta">';
    html += '<div class="detail-meta-item"><div class="meta-label">状态</div><div class="meta-value"><span class="badge badge-' + getStateColor(group.state) + '">' + escapeHtml(group.state) + '</span></div></div>';
    html += '<div class="detail-meta-item"><div class="meta-label">协议</div><div class="meta-value">' + escapeHtml(group.protocol || '-') + '</div></div>';
    html += '<div class="detail-meta-item"><div class="meta-label">成员数</div><div class="meta-value">' + (group.members ? group.members.length : 0) + '</div></div>';
    html += '</div>';

    // 合并：分区消费详情（成员 + Offsets 合并为一个表格）
    // 构建 topic_partition -> member 的映射
    var memberMap = {};  // key: "topic-partition" -> member
    if (group.members && group.members.length > 0) {
        group.members.forEach(function(member) {
            if (member.assignments && member.assignments.length > 0) {
                member.assignments.forEach(function(assignment) {
                    memberMap[assignment] = member;
                });
            }
        });
    }

    html += '<h6 class="mb-2"><i class="bi bi-table me-1"></i>分区消费详情</h6>';
    html += '<div class="table-responsive"><table class="table table-sm"><thead><tr>';
    html += '<th>Topic</th><th>分区</th><th>消费者</th><th>Host</th><th>Offset</th><th>Log End</th><th>Lag</th></tr></thead><tbody>';

    if (group.offsets && group.offsets.length > 0) {
        group.offsets.forEach(function(offset) {
            var assignmentKey = offset.topic + '-' + offset.partition;
            var member = memberMap[assignmentKey];
            var lagClass = offset.lag > 0 ? 'text-danger fw-bold' : 'text-success';
            html += '<tr>';
            html += '<td>' + escapeHtml(offset.topic) + '</td>';
            html += '<td><strong>' + offset.partition + '</strong></td>';
            html += '<td><code class="small">' + (member ? escapeHtml(member.clientId || member.memberId || '-') : '<span class="text-muted">-</span>') + '</code></td>';
            html += '<td><small>' + (member ? escapeHtml(member.host || '-') : '<span class="text-muted">-</span>') + '</small></td>';
            html += '<td>' + formatNumber(offset.currentOffset) + '</td>';
            html += '<td>' + formatNumber(offset.logEndOffset) + '</td>';
            html += '<td class="' + lagClass + '">' + formatNumber(offset.lag) + '</td>';
            html += '</tr>';
        });
    } else if (group.members && group.members.length > 0) {
        // 没有 offsets 时回退显示成员
        group.members.forEach(function(member) {
            html += '<tr>';
            html += '<td colspan="3"><code class="small">' + escapeHtml(member.clientId || member.memberId || '-') + '</code></td>';
            html += '<td><small>' + escapeHtml(member.host || '-') + '</small></td>';
            html += '<td colspan="3"><small class="text-muted">' + (member.assignments ? member.assignments.join(', ') : '-') + '</small></td>';
            html += '</tr>';
        });
    } else {
        html += '<tr><td colspan="7" class="text-center text-muted py-2">暂无数据</td></tr>';
    }

    html += '</tbody></table></div>';

    return html;
}

// 查看消费者组统计
async function viewGroupStats(groupId) {
    try {
        const response = await fetchWithTimeout(`${API_BASE}/${currentCluster}/consumer-groups/${encodeURIComponent(groupId)}/stats`);
        const data = await response.json();

        if (data.success) {
            const stats = data.data;
            let statsHtml = `
                <div class="p-3">
                    <h4 class="mb-4"><i class="bi bi-bar-chart me-2"></i>统计信息 - ${escapeHtml(groupId)}</h4>
                    <div class="row">
                        <div class="col-md-6 mb-3">
                            <div class="p-3 bg-light rounded">
                                <small class="text-muted">状态</small>
                                <div class="mt-1"><span class="badge badge-${getStateColor(stats.state)}">${stats.state}</span></div>
                            </div>
                        </div>
                        <div class="col-md-6 mb-3">
                            <div class="p-3 bg-light rounded">
                                <small class="text-muted">消息总量</small>
                                <div class="mt-1 fw-bold fs-5">${formatNumber(stats.totalMessages)}</div>
                            </div>
                        </div>
                        <div class="col-md-6 mb-3">
                            <div class="p-3 bg-light rounded">
                                <small class="text-muted">已提交总量</small>
                                <div class="mt-1 fw-bold fs-5">${formatNumber(stats.totalCommitted)}</div>
                            </div>
                        </div>
                        <div class="col-md-6 mb-3">
                            <div class="p-3 bg-light rounded">
                                <small class="text-muted">积压总量</small>
                                <div class="mt-1 fw-bold fs-5 ${stats.totalLag > 0 ? 'text-danger' : 'text-success'}">${formatNumber(stats.totalLag)}</div>
                            </div>
                        </div>
                        <div class="col-md-4 mb-3">
                            <div class="p-3 bg-light rounded">
                                <small class="text-muted">Topic数量</small>
                                <div class="mt-1 fw-bold">${stats.topicCount}</div>
                            </div>
                        </div>
                        <div class="col-md-4 mb-3">
                            <div class="p-3 bg-light rounded">
                                <small class="text-muted">分区数量</small>
                                <div class="mt-1 fw-bold">${stats.partitionCount}</div>
                            </div>
                        </div>
                        <div class="col-md-4 mb-3">
                            <div class="p-3 bg-light rounded">
                                <small class="text-muted">成员数量</small>
                                <div class="mt-1 fw-bold">${stats.memberCount}</div>
                            </div>
                        </div>
                    </div>
                </div>
            `;
            showDetailModal('消费者组统计', statsHtml);
        } else {
            // 避免接口异常时静默失败
            showToast('获取统计信息失败: ' + (data.error || '未知错误'), 'error');
        }
    } catch (error) {
        showToast('请求失败: ' + error.message, 'error');
    }
}

function formatNumber(num) {
    if (num === undefined || num === null) return '-';
    return num.toString().replace(/\B(?=(\d{3})+(?!\d))/g, ',');
}

// 消费消息
async function consumeMessages() {
    const topic = document.getElementById('consumeTopic').value.trim();
    const maxMessages = parseInt(document.getElementById('maxMessages').value) || 100;
    const timeoutMs = parseInt(document.getElementById('timeoutMs').value) || 5000;

    if (!topic) {
        showToast('请输入Topic名称', 'error');
        return;
    }

    try {
        showLoading();
        const response = await fetch(`${API_BASE}/${currentCluster}/consume`, {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json'
            },
            body: JSON.stringify({
                topic: topic,
                maxMessages: maxMessages,
                timeoutMs: timeoutMs
            })
        });

        const data = await response.json();

        if (data.success) {
            const tbody = document.querySelector('#messagesTable tbody');
            tbody.innerHTML = '';

            if (!data.data || data.data.length === 0) {
                tbody.innerHTML = `
                    <tr>
                        <td colspan="6" class="text-center py-5">
                            <div class="empty-state">
                                <i class="bi bi-inbox"></i>
                                <h5>暂无消息</h5>
                                <p class="text-muted">该Topic下没有消息或消费超时</p>
                            </div>
                        </td>
                    </tr>
                `;
            } else {
                data.data.forEach(msg => {
                    const row = tbody.insertRow();
                    row.innerHTML = `
                        <td>${msg.partition}</td>
                        <td><span class="broker-id">${msg.offset}</span></td>
                        <td><code>${escapeHtml(msg.key || '-')}</code></td>
                        <td><span class="message-value" title="${escapeHtml(msg.value)}">${escapeHtml(truncateString(msg.value, 100))}</span></td>
                        <td>${msg.timestamp}</td>
                        <td><code class="small">${JSON.stringify(msg.headers || {})}</code></td>
                    `;
                });
            }

            showToast(`成功消费 ${data.data.length} 条消息`, 'success');
        } else {
            showToast('消费失败: ' + data.error, 'error');
        }
        hideLoading();
    } catch (error) {
        console.error('[loadClusterConfigs] 错误堆栈:', error.stack);
        hideLoading();
        showToast('请求失败: ' + error.message, 'error');
    }
}

/**
 * 加载 Topic 名称到消息浏览/生产下拉框（从 MySQL 读取）
 */
async function loadTopicSelects() {
    // 仅「消息浏览 / 生产」页存在 Topic 下拉框；其它页面（如 topics）调用直接返回，避免多余的 /topic-names 请求
    if (!document.getElementById('consumeTopic') && !document.getElementById('produceTopic')) {
        return;
    }
    try {
        await ensureClustersLoaded();
        const response = await fetchWithTimeout(`${API_BASE}/${currentCluster}/topic-names`);
        const data = await response.json();
        if (data.success && data.data) {
            const names = data.data;
            [ 'consumeTopic', 'produceTopic' ].forEach(id => {
                const sel = document.getElementById(id);
                if (!sel) return;
                const currentVal = sel.value;
                sel.innerHTML = '<option value="">-- 请选择 Topic --</option>';
                names.forEach(name => {
                    sel.innerHTML += `<option value="${escapeHtml(name)}">${escapeHtml(name)}</option>`;
                });
                sel.value = currentVal;
            });
        }
    } catch (e) {
        console.warn('加载 Topic 下拉列表失败', e);
    }
}

/**
 * 带超时的 fetch 封装，防止后端阻塞时页面卡死
 */
function fetchWithTimeout(url, options = {}, timeoutMs = 15000) {
    const controller = new AbortController();
    const timeoutId = setTimeout(() => controller.abort(), timeoutMs);
    return fetch(url, { ...options, signal: controller.signal })
        .then(function (res) {
            if (res.status === 403) {
                try { showToast('无权限执行该操作', 'error'); } catch (e) { /* ignore */ }
            }
            return res;
        })
        .finally(() => clearTimeout(timeoutId));
}

function escapeHtml(str) {
    if (!str) return '';
    const div = document.createElement('div');
    div.textContent = str;
    return div.innerHTML;
}

function truncateString(str, maxLength) {
    if (!str) return '-';
    return str.length > maxLength ? str.substring(0, maxLength) + '...' : str;
}

/** 后端时间字符串（yyyy-MM-ddTHH:mm:ss[.SSS]）格式化为 "yyyy-MM-dd HH:mm:ss" */
function fmtTime(t) {
    if (!t) return '-';
    return String(t).replace('T', ' ').substring(0, 19);
}

// 发送消息
async function produceMessage() {
    var topicEl = document.getElementById('produceTopic');
    var keyEl = document.getElementById('producerKey');
    var valueEl = document.getElementById('producerValue');
    var compressionEl = document.getElementById('producerCompression');
    if (!topicEl || !valueEl) return;

    var topic = topicEl.value.trim();
    var key = keyEl ? keyEl.value.trim() : '';
    var value = valueEl.value;
    var compressionType = compressionEl ? compressionEl.value : 'none';

    if (!topic) { showToast('请输入 Topic 名称', 'error'); return; }
    if (!value) { showToast('请输入消息内容', 'error'); return; }

    await ensureClustersLoaded();
    await doProduce(topic, key, value, compressionType, true);
}

// 批量发送100条
async function produceBatch() {
    var topicEl = document.getElementById('produceTopic');
    var valueEl = document.getElementById('producerValue');
    if (!topicEl || !valueEl) return;

    var topic = topicEl.value.trim();
    var baseValue = valueEl.value || 'batch-test-message';
    if (!topic) { showToast('请输入 Topic 名称', 'error'); return; }

    await ensureClustersLoaded();

    var successCount = 0, failCount = 0;
    showLoading();
    for (var i = 0; i < 100; i++) {
        var result = await doProduce(topic, null, baseValue + ' [' + (i + 1) + '/100]', 'none', false);
        if (result) successCount++; else failCount++;
    }
    hideLoading();
    showToast('批量发送完成：成功 ' + successCount + ' 条，失败 ' + failCount + ' 条', successCount > 0 ? 'success' : 'error');
}

async function doProduce(topic, key, value, compressionType, showResult) {
    try {
        var response = await fetch(API_BASE + '/' + currentCluster + '/produce', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ topic: topic, key: key || null, value: value, compressionType: compressionType || 'none' })
        });
        var data = await response.json();
        if (showResult) {
            if (data.success) {
                showToast('发送成功! Partition: ' + data.data.partition + ', Offset: ' + data.data.offset, 'success');
                var ev = document.getElementById('producerValue');
                if (ev) ev.value = '';
            } else {
                showToast('发送失败: ' + data.error, 'error');
            }
        }
        return data.success;
    } catch (error) {
        if (showResult) showToast('请求失败: ' + error.message, 'error');
        return false;
    }
}

// 显示/隐藏加载状态：compat 加载后委托 feedback，未加载时保留 legacy fallback
function showLoading() {
    if (window.kafkamonitor && typeof window.kafkamonitor.showLoading === 'function') {
        return window.kafkamonitor.showLoading();
    }
    const existing = document.getElementById('loadingOverlay');
    if (existing) return existing;

    const overlay = document.createElement('div');
    overlay.id = 'loadingOverlay';
    overlay.className = 'spinner-overlay';
    overlay.innerHTML = '<div class="spinner"></div>';
    document.body.appendChild(overlay);
    return overlay;
}

function hideLoading() {
    if (window.kafkamonitor && typeof window.kafkamonitor.hideLoading === 'function') {
        return window.kafkamonitor.hideLoading();
    }
    const overlay = document.getElementById('loadingOverlay');
    if (overlay) overlay.remove();
}

// 检查是否有启用的集群
function hasEnabledClusters() {
    return allClustersCache.some(c => c.enabled);
}

// 所有集群已停用的空状态显示
function showNoEnabledClusters(tbodySelector, colspan) {
    const tbody = document.querySelector(tbodySelector);
    if (tbody) {
        tbody.innerHTML = `
            <tr>
                <td colspan="${colspan}" class="text-center py-5">
                    <div class="empty-state">
                        <i class="bi bi-power"></i>
                        <h5>没有可用的集群</h5>
                        <p class="text-muted">所有集群已处于停用状态，请在"集群配置"中启用</p>
                    </div>
                </td>
            </tr>
        `;
    }
}

// Toast通知：compat.js 加载后委托统一安全实现，未加载时保留 legacy fallback 给未迁页面
function showToast(message, type = 'info') {
    if (window.kafkamonitor && typeof window.kafkamonitor.showToast === 'function') {
        return window.kafkamonitor.showToast(message, type);
    }
    const container = document.getElementById('toastContainer');
    if (!container) return null;
    const toast = document.createElement('div');
    toast.className = 'toast show';
    toast.innerHTML = `
        <div class="toast-body p-3">
            <div class="d-flex align-items-center">
                <i class="bi bi-${type === 'success' ? 'check-circle-fill text-success' : type === 'error' ? 'exclamation-circle-fill text-danger' : 'info-circle-fill text-primary'} me-2"></i>
                <span>${message}</span>
            </div>
        </div>
    `;
    container.appendChild(toast);

    setTimeout(() => {
        toast.classList.remove('show');
        setTimeout(() => toast.remove(), 300);
    }, 3000);
    return toast;
}

// 统一确认模态：compat 加载后走 feedback.confirmAction，否则降级为原生 confirm
function confirmAction(message, options) {
    if (window.kafkamonitor && typeof window.kafkamonitor.confirmAction === 'function') {
        return window.kafkamonitor.confirmAction(message, options);
    }
    return Promise.resolve(window.confirm(message));
}

// 登出
async function logout() {
    try {
        await fetch('/api/auth/logout', { method: 'POST' });
    } catch (e) {
        // ignore
    }
    window.location.href = '/login';
}

// ==================== 权限感知 ====================
let USER_AUTH = { username: null, nickname: null, roles: [], permissions: [] };

/** 当前用户是否拥有某权限 */
function can(perm) {
    return (USER_AUTH.permissions || []).indexOf(perm) >= 0;
}

/** 是否拥有任一权限 */
function canAny(perms) {
    return (perms || []).some(can);
}

/** 根据权限显隐界面元素（[data-perm]）。服务端仍会强制校验。 */
function applyPermissionUI() {
    // 门户页顶部平铺的系统管理入口：四项均无权限时整组隐藏（避免空白占位）
    var portalAdmin = document.getElementById('portalAdminActions');
    if (portalAdmin) {
        portalAdmin.style.display = canAny(['cluster:manage', 'user:manage', 'role:manage', 'audit:view']) ? 'flex' : 'none';
    }
    document.querySelectorAll('[data-perm]').forEach(function (el) {
        el.style.display = can(el.getAttribute('data-perm')) ? '' : 'none';
    });
}

// 加载当前用户信息（含角色与权限）
async function loadCurrentUser() {
    try {
        const response = await fetch('/api/auth/user');
        const data = await response.json();
        if (data.success && data.data) {
            USER_AUTH = data.data;
            const name = data.data.nickname || data.data.username;
            const el = document.getElementById('currentUserDisplay');
            if (el) el.textContent = name;
            const portalEl = document.getElementById('portalUser');
            if (portalEl) portalEl.textContent = name;
            applyPermissionUI();
        }
    } catch (e) {
        // ignore
    }
}

// ==================== 修改密码 ====================
function openChangePasswordModal() {
    var modalEl = document.getElementById('changePasswordModal');
    if (!modalEl) return;
    document.getElementById('cpOld').value = '';
    document.getElementById('cpNew').value = '';
    document.getElementById('cpConfirm').value = '';
    new bootstrap.Modal(modalEl).show();
}

async function submitChangePassword() {
    var oldP = document.getElementById('cpOld').value;
    var newP = document.getElementById('cpNew').value;
    var confirmP = document.getElementById('cpConfirm').value;
    if (!oldP || !newP) { showToast('请填写原密码和新密码', 'error'); return; }
    if (newP !== confirmP) { showToast('两次输入的新密码不一致', 'error'); return; }
    try {
        var res = await fetch('/api/auth/change-password', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ oldPassword: oldP, newPassword: newP })
        });
        var data = await res.json();
        if (data.success) {
            var inst = bootstrap.Modal.getInstance(document.getElementById('changePasswordModal'));
            if (inst) inst.hide();
            showToast('密码修改成功', 'success');
        } else {
            showToast(data.error || '修改失败', 'error');
        }
    } catch (e) {
        showToast('请求失败: ' + e.message, 'error');
    }
}

// 加载当前用户信息（所有页面通用）
document.addEventListener('DOMContentLoaded', function() {
    loadCurrentUser();
    if (new URLSearchParams(window.location.search).get('changePassword') === '1') {
        setTimeout(function() {
            if (typeof openChangePasswordModal === 'function') openChangePasswordModal();
            showToast('首次登录或密码已重置，请修改密码', 'info');
        }, 500);
    }
});

// ==================== 集群配置管理 ====================

// 当前编辑的集群ID（null表示新增模式）
let editingClusterId = null;
// 所有集群数据的缓存
let allClustersCache = [];
// 是否已完成一次集群配置加载（避免同页重复请求 /api/clusters）
let clustersLoaded = false;
// 在途的集群配置请求（并发调用复用同一请求，避免重复发起）
let clustersLoadPromise = null;

// 加载集群配置列表（包括已停用的）
// 可在任何页面安全调用：缓存集群数据 + 更新集群选择器，仅当存在配置表格时才渲染
// force=true 时强制刷新（新增 / 编辑 / 启停 / 删除集群后调用）
async function loadClusterConfigs(force) {
    if (!force) {
        if (clustersLoaded && allClustersCache.length > 0) return; // 已加载，直接复用
        if (clustersLoadPromise) return clustersLoadPromise;       // 在途请求去重
    }
    clustersLoadPromise = doLoadClusterConfigs();
    try {
        await clustersLoadPromise;
    } finally {
        clustersLoadPromise = null;
    }
}

// 实际拉取并渲染集群配置
async function doLoadClusterConfigs() {
    try {
        showLoading();
        // 集群配置页（管理员）取全量含凭据；其它页面只需脱敏的启用集群做选择校验
        const url = isClusterConfigPage() ? '/api/clusters' : '/api/clusters/enabled';
        const response = await fetch(url);
        const data = await response.json();

        if (!data.success) {
            showToast('加载失败: ' + data.error, 'error');
            hideLoading();
            return;
        }

        allClustersCache = data.data || [];
        clustersLoaded = true;

        // 渲染配置表格（仅集群配置页存在，防御性检查所有DOM操作）
        try {
            var tbody = document.querySelector('#clusterConfigsTable tbody');
            if (tbody) {
                tbody.innerHTML = '';
                if (allClustersCache.length === 0) {
                    tbody.innerHTML = '<tr><td colspan="8" class="text-center py-5"><div class="empty-state"><i class="bi bi-server"></i><h5>暂无集群配置</h5><p class="text-muted">点击"添加集群"按钮添加新的集群</p></div></td></tr>';
                } else {
                    allClustersCache.forEach(function(cluster) {
                        var row = tbody.insertRow();
                        if (!cluster.enabled) row.style.opacity = '0.5';
                        row.innerHTML =
                            '<td>' + (cluster.id != null ? cluster.id : '') + '</td>' +
                            '<td><strong>' + escapeHtml(cluster.clusterName || '') + '</strong>' +
                            (!cluster.enabled ? '<span class="badge badge-secondary ms-2">已停用</span>' : '') + '</td>' +
                            '<td><code>' + escapeHtml(cluster.bootstrapServers || '') + '</code></td>' +
                            '<td id="connect-cell-' + escapeHtml(cluster.clusterName || '').replace(/[^a-zA-Z0-9_-]/g, '_') + '">' +
                            (cluster.connectUrl ? '<code>' + escapeHtml(cluster.connectUrl) + '</code>' : '<span class="text-muted">-</span>') + '</td>' +
                            '<td><span class="badge badge-info">' + escapeHtml(cluster.securityProtocol || '') + '</span></td>' +
                            '<td><span class="badge badge-' + (cluster.enabled ? 'success' : 'danger') + '">' + (cluster.enabled ? '启用' : '停用') + '</span></td>' +
                            '<td>' + (escapeHtml(cluster.remark) || '-') + '</td>' +
                            '<td><div class="action-buttons">' +
                            '<button class="btn-info-action" onclick="editCluster(' + cluster.id + ')" title="编辑"><i class="bi bi-pencil"></i></button>' +
                            '<button class="' + (cluster.enabled ? 'btn-warning-action' : 'btn-info-action') + '" onclick="toggleCluster(' + cluster.id + ', ' + (!cluster.enabled) + ')" title="' + (cluster.enabled ? '停用' : '启用') + '"><i class="bi bi-power"></i></button>' +
                            '<button class="btn-danger-action" onclick="deleteCluster(' + cluster.id + ', \'' + escapeHtml(cluster.clusterName || '') + '\')" title="删除"><i class="bi bi-trash"></i></button>' +
                            '</div></td>';
                    });
                }
            }
        } catch (renderErr) {
            console.error('渲染集群配置表格时出错:', renderErr);
        }

        // 校验并落地「门户选择的集群」（门户/集群配置页无需；无效时回到门户）
        if (requiresCluster()) {
            initCurrentClusterFromStorage(allClustersCache);
        }

        // 异步加载每个集群的 Connect 实例徽章
        loadConnectBadgesForClusters();

        hideLoading();
    } catch (error) {
        console.error('[loadClusterConfigs] 错误堆栈:', error.stack);
        hideLoading();
        showToast('请求失败: ' + error.message, 'error');
    }
}

// 为集群配置表格加载 Connect 实例徽章（并发请求，避免逐个集群串行等待）
async function loadConnectBadgesForClusters() {
    if (!allClustersCache || allClustersCache.length === 0) return;
    await Promise.all(allClustersCache.map(function (cluster) {
        var cellId = 'connect-cell-' + (cluster.clusterName || '').replace(/[^a-zA-Z0-9_-]/g, '_');
        var cell = document.getElementById(cellId);
        if (!cell) return Promise.resolve();
        return fetchWithTimeout(API_BASE + '/' + encodeURIComponent(cluster.clusterName) + '/connect-clusters')
            .then(function (res) { return res.json(); })
            .then(function (data) {
                var instances = (data.success && data.data) ? data.data : [];
                var badges = instances.map(function (inst) {
                    var cls = inst.enabled ? 'badge-success' : 'badge-secondary';
                    return '<span class="badge ' + cls + '" title="' + escapeHtml(inst.connectUrl) + '" style="margin-right:3px;font-weight:normal;">' +
                        escapeHtml(inst.connectName) + '</span>';
                }).join('');
                if (badges) {
                    // 若有旧的 connectUrl，保留显示
                    var legacy = cluster.connectUrl ? '<code class="me-1">' + escapeHtml(cluster.connectUrl) + '</code>' : '';
                    cell.innerHTML = legacy + badges;
                }
                // 否则保留原 connectUrl 显示（或 -）
            })
            .catch(function (e) {
                console.warn('加载 Connect 实例徽章失败:', cluster.clusterName, e && e.message);
            });
    }));
}

// 校验并落地「门户选择的集群」，同步侧边栏当前集群展示
function initCurrentClusterFromStorage(clusters) {
    var enabled = (clusters || []).filter(function (c) { return c.enabled; });
    var stored = getStoredCluster();
    if (!stored || !enabled.some(function (c) { return c.clusterName === stored; })) {
        // 已选集群不存在或已停用 → 清除选择并回到门户
        clearStoredCluster();
        window.location.replace(CLUSTER_PORTAL_PATH);
        return false;
    }
    currentCluster = stored;
    setCurrentClusterDisplay(stored);
    return true;
}

// 同步侧边栏「当前集群」展示
function setCurrentClusterDisplay(name) {
    var el = document.getElementById('currentClusterName');
    if (el) el.textContent = name || '-';
}

// ==================== 集群选择门户 ====================

// ==================== 门户内嵌系统管理视图 ====================

/** 可在门户内嵌显示的系统管理页（不跳转独立页面） */
var PORTAL_VIEWS = {
    users: { title: '用户管理', icon: 'bi-person-gear', url: '/page/users?embed=1' },
    roles: { title: '角色权限', icon: 'bi-shield-lock', url: '/page/roles?embed=1' },
    audit: { title: '审计日志', icon: 'bi-journal-text', url: '/page/audit?embed=1' }
};

/** 在门户内打开系统管理视图（隐藏集群列表，iframe 内嵌对应页面） */
function openPortalView(view) {
    var cfg = PORTAL_VIEWS[view];
    if (!cfg) return;
    var wrap = document.getElementById('portalEmbedWrap');
    var frame = document.getElementById('portalEmbedFrame');
    if (!wrap || !frame) return;

    var main = document.getElementById('portalMain');
    var header = document.getElementById('portalSectionHeader');
    if (main) main.style.display = 'none';
    if (header) header.style.display = 'none';

    var title = document.getElementById('portalViewTitle');
    if (title) title.textContent = cfg.title;
    var icon = document.getElementById('portalViewIcon');
    if (icon) icon.className = 'bi ' + cfg.icon + ' me-2';

    wrap.style.display = '';
    frame.src = cfg.url;
    try {
        history.replaceState({ portalView: view }, '', '/page/clusters?view=' + view);
    } catch (e) {
        // ignore
    }
    window.scrollTo(0, 0);
}

/** 关闭内嵌视图，回到集群列表 */
function closePortalView() {
    var frame = document.getElementById('portalEmbedFrame');
    if (frame) frame.src = 'about:blank';
    var wrap = document.getElementById('portalEmbedWrap');
    if (wrap) wrap.style.display = 'none';
    var main = document.getElementById('portalMain');
    if (main) main.style.display = '';
    var header = document.getElementById('portalSectionHeader');
    if (header) header.style.display = '';
    try {
        history.replaceState(null, '', '/page/clusters');
    } catch (e) {
        // ignore
    }
}

/** 刷新/直连 ?view=users 时恢复内嵌视图 */
function initPortalViewFromUrl() {
    var view = new URLSearchParams(window.location.search).get('view');
    if (view && PORTAL_VIEWS[view]) openPortalView(view);
}

/** 门户页：管理员看全部集群（含停用），普通用户仅看已启用（脱敏） */
async function loadPortalClusters() {
    var container = document.getElementById('portalClusters');
    if (!container) return;
    try {
        showLoading();
        // 用户权限可能尚未加载完成，先确保已知当前用户
        if (!USER_AUTH.username) {
            await loadCurrentUser();
        }
        var res = await fetchWithTimeout(can('cluster:manage') ? '/api/clusters' : '/api/clusters/enabled');
        var data = await res.json();
        hideLoading();
        if (!data.success) {
            container.innerHTML = '<div class="col-12"><div class="empty-state"><i class="bi bi-exclamation-circle"></i><h5>加载失败</h5><p>' + escapeHtml(data.error || '') + '</p></div></div>';
            return;
        }
        allClustersCache = data.data || [];
        renderPortalClusters();
    } catch (e) {
        hideLoading();
        container.innerHTML = '<div class="col-12"><div class="empty-state"><i class="bi bi-exclamation-circle"></i><h5>请求失败</h5><p>' + escapeHtml(e.message) + '</p></div></div>';
    }
}

/** 渲染门户集群卡片 */
function renderPortalClusters() {
    var container = document.getElementById('portalClusters');
    if (!container) return;
    var list = (allClustersCache || []).slice();
    var enabledCount = list.filter(function (c) { return c.enabled; }).length;
    var summaryEl = document.getElementById('portalSummary');
    if (summaryEl) {
        summaryEl.textContent = '共 ' + list.length + ' 个集群，' + enabledCount + ' 个已启用';
    }
    if (list.length === 0) {
        container.innerHTML = '<div class="col-12"><div class="empty-state"><i class="bi bi-server"></i>' +
            '<h5>还没有集群</h5><p>点击右上角「新建集群」添加第一个 Kafka 集群</p></div></div>';
        return;
    }
    container.innerHTML = list.map(function (c) {
        var enabled = !!c.enabled;
        return '<div class="col-xl-4 col-lg-6">' +
          '<div class="card h-100 portal-card' + (enabled ? '' : ' portal-card-off') + '">' +
            '<div class="card-body d-flex flex-column">' +
              '<div class="d-flex justify-content-between align-items-start mb-2">' +
                '<h5 class="mb-0"><i class="bi bi-hdd-network me-2" style="color:var(--brand-1)"></i>' + escapeHtml(c.clusterName || '') + '</h5>' +
                (enabled ? '<span class="badge badge-success">已启用</span>' : '<span class="badge badge-secondary">已停用</span>') +
              '</div>' +
              '<div class="portal-meta">' +
                '<div><i class="bi bi-diagram-3 me-1"></i><code>' + escapeHtml(c.bootstrapServers || '-') + '</code></div>' +
                '<div><i class="bi bi-shield-lock me-1"></i>' + escapeHtml(c.securityProtocol || 'PLAINTEXT') + '</div>' +
                (c.connectUrl ? '<div><i class="bi bi-plug me-1"></i><code>' + escapeHtml(c.connectUrl) + '</code></div>' : '') +
                (c.remark ? '<div class="text-muted"><i class="bi bi-info-circle me-1"></i>' + escapeHtml(c.remark) + '</div>' : '') +
              '</div>' +
              '<div class="mt-auto d-flex gap-2 pt-3">' +
                (enabled
                  ? '<button class="btn btn-primary btn-sm flex-fill" onclick="enterClusterById(' + c.id + ')"><i class="bi bi-box-arrow-in-right me-1"></i>进入监控</button>'
                  : '<button class="btn btn-outline-secondary btn-sm flex-fill" disabled><i class="bi bi-slash-circle me-1"></i>已停用</button>') +
                (can('cluster:manage')
                  ? '<button class="btn btn-outline-secondary btn-sm" onclick="editCluster(' + c.id + ')" title="编辑"><i class="bi bi-pencil"></i></button>'
                    + '<button class="btn btn-outline-secondary btn-sm" onclick="toggleClusterById(' + c.id + ')" title="' + (enabled ? '停用' : '启用') + '"><i class="bi bi-power"></i></button>'
                    + '<button class="btn btn-outline-secondary btn-sm" onclick="deleteClusterById(' + c.id + ')" title="删除"><i class="bi bi-trash"></i></button>'
                  : '') +
              '</div>' +
            '</div>' +
          '</div>' +
        '</div>';
    }).join('');
}

function findClusterById(id) {
    return (allClustersCache || []).find(function (c) { return c.id === id; });
}

function enterClusterById(id) {
    var c = findClusterById(id);
    if (!c) { showToast('集群不存在', 'error'); return; }
    if (!c.enabled) { showToast('该集群已停用，请先启用', 'error'); return; }
    enterCluster(c.clusterName);
}

function toggleClusterById(id) {
    var c = findClusterById(id);
    if (!c) return;
    toggleCluster(c.id, !c.enabled);
}

function deleteClusterById(id) {
    var c = findClusterById(id);
    if (!c) return;
    deleteCluster(c.id, c.clusterName);
}

/** 集群列表刷新（门户 / 集群配置页通用） */
function refreshClusterLists() {
    if (document.getElementById('portalClusters')) {
        loadPortalClusters();
    } else {
        loadClusterConfigs(true); // 集群增删改后强制刷新缓存
    }
}

/** 打开「新建集群」弹窗（门户与集群配置页通用） */
function prepareAddCluster() {
    setupAddMode();
}

// 设置模态框为新增模式
function setupAddMode() {
    editingClusterId = null;
    document.getElementById('editClusterId').value = '';
    document.getElementById('clusterModalTitle').innerHTML = '<i class="bi bi-plus-circle me-2"></i>添加Kafka集群';
    document.getElementById('clusterSaveBtn').innerHTML = '<i class="bi bi-check-lg me-1"></i> 保存';
    document.getElementById('clusterForm').reset();
    document.getElementById('securityProtocol').value = 'PLAINTEXT';
    document.getElementById('enabled').checked = true;
    toggleSecurityFields();
}

// 设置模态框为编辑模式
function setupEditMode(cluster) {
    editingClusterId = cluster.id;
    document.getElementById('editClusterId').value = cluster.id;
    document.getElementById('clusterModalTitle').innerHTML = '<i class="bi bi-pencil-square me-2"></i>编辑集群 - ' + escapeHtml(cluster.clusterName);
    document.getElementById('clusterSaveBtn').innerHTML = '<i class="bi bi-check-lg me-1"></i> 更新';

    // 填充表单数据
    document.getElementById('clusterName').value = cluster.clusterName || '';
    document.getElementById('bootstrapServers').value = cluster.bootstrapServers || '';
    document.getElementById('securityProtocol').value = cluster.securityProtocol || 'PLAINTEXT';
    document.getElementById('saslMechanism').value = cluster.saslMechanism || 'PLAIN';
    document.getElementById('saslJaasConfig').value = cluster.saslJaasConfig || '';
    document.getElementById('sslTruststoreLocation').value = cluster.sslTruststoreLocation || '';
    document.getElementById('sslTruststorePassword').value = cluster.sslTruststorePassword || '';
    document.getElementById('sslKeystoreLocation').value = cluster.sslKeystoreLocation || '';
    document.getElementById('sslKeystorePassword').value = cluster.sslKeystorePassword || '';
    document.getElementById('sslKeyPassword').value = cluster.sslKeyPassword || '';
    document.getElementById('enabled').checked = cluster.enabled !== undefined ? cluster.enabled : true;
    document.getElementById('connectUrl').value = cluster.connectUrl || '';
    document.getElementById('remark').value = cluster.remark || '';

    toggleSecurityFields();
}

// 统一保存函数（处理新增和编辑）
async function saveCluster() {
    const clusterName = document.getElementById('clusterName').value.trim();
    const bootstrapServers = document.getElementById('bootstrapServers').value.trim();

    if (!clusterName || !bootstrapServers) {
        showToast('请填写必填项（集群名称和Broker地址）', 'error');
        return;
    }

    const clusterData = {
        clusterName: clusterName,
        bootstrapServers: bootstrapServers,
        securityProtocol: document.getElementById('securityProtocol').value,
        saslMechanism: document.getElementById('saslMechanism').value,
        saslJaasConfig: document.getElementById('saslJaasConfig').value.trim() || null,
        sslTruststoreLocation: document.getElementById('sslTruststoreLocation').value.trim() || null,
        sslTruststorePassword: document.getElementById('sslTruststorePassword').value || null,
        sslKeystoreLocation: document.getElementById('sslKeystoreLocation').value.trim() || null,
        sslKeystorePassword: document.getElementById('sslKeystorePassword').value || null,
        sslKeyPassword: document.getElementById('sslKeyPassword').value || null,
        enabled: document.getElementById('enabled').checked,
        connectUrl: document.getElementById('connectUrl').value.trim() || null,
        remark: document.getElementById('remark').value.trim() || null
    };

    try {
        showLoading();

        let response;
        if (editingClusterId) {
            // 编辑模式 - 使用 PUT
            response = await fetch(`/api/clusters/${editingClusterId}`, {
                method: 'PUT',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(clusterData)
            });
        } else {
            // 新增模式 - 使用 POST
            response = await fetch('/api/clusters', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(clusterData)
            });
        }

        const data = await response.json();

        if (data.success) {
            showToast(editingClusterId ? '集群更新成功' : '集群添加成功', 'success');
            bootstrap.Modal.getInstance(document.getElementById('addClusterModal')).hide();
            resetClusterForm();
            refreshClusterLists();
        } else {
            showToast('操作失败: ' + data.error, 'error');
        }
        hideLoading();
    } catch (error) {
        console.error('[loadClusterConfigs] 错误堆栈:', error.stack);
        hideLoading();
        showToast('请求失败: ' + error.message, 'error');
    }
}

// 重置集群表单
function resetClusterForm() {
    editingClusterId = null;
    document.getElementById('clusterForm').reset();
    document.getElementById('securityProtocol').value = 'PLAINTEXT';
    document.getElementById('enabled').checked = true;
    toggleSecurityFields();
}

// 编辑集群 - 加载数据到模态框
async function editCluster(id) {
    // 先从缓存中查找集群数据（用于获取基础信息/回退）
    let cluster = allClustersCache.find(c => c.id === id);
    try {
        const response = await fetch('/api/clusters');
        const data = await response.json();
        if (data && data.success && Array.isArray(data.data)) {
            allClustersCache = data.data;
            const latest = data.data.find(c => c.id === id);
            if (latest) {
                cluster = latest;
            }
        }
    } catch (error) {
        console.error('[editCluster] 拉取最新集群数据失败，使用缓存:', error);
    }

    if (!cluster) {
        showToast('未找到集群数据', 'error');
        return;
    }

    setupEditMode(cluster);
    const modal = new bootstrap.Modal(document.getElementById('addClusterModal'));
    modal.show();
}

// 停用/启用集群（下线集群时使用，不删除数据）
async function toggleCluster(id, enabled) {
    const action = enabled ? '启用' : '停用';
    if (!enabled && !confirm(`确定要停用此集群吗？\n\n停用后，该集群将无法进入监控（在集群门户显示为已停用），但配置数据会保留。`)) {
        return;
    }

    try {
        const response = await fetch(`/api/clusters/${id}/toggle`, {
            method: 'PATCH',
            headers: {
                'Content-Type': 'application/json'
            },
            body: JSON.stringify({ enabled: enabled })
        });

        const data = await response.json();

        if (data.success) {
            showToast(`集群已${action}`, 'success');
            refreshClusterLists();
        } else {
            showToast('操作失败: ' + data.error, 'error');
        }
    } catch (error) {
        showToast('请求失败: ' + error.message, 'error');
    }
}

// 删除集群（物理删除）
async function deleteCluster(id, clusterName) {
    if (!await confirmAction(`确定要删除集群"${clusterName}"吗？\n\n此操作不可恢复，将从数据库中删除所有配置信息！`, {
        title: '删除确认', confirmText: '确认删除', level: 'danger'
    })) {
        return;
    }

    try {
        showLoading();
        const response = await fetch(`/api/clusters/${id}`, {
            method: 'DELETE'
        });

        const data = await response.json();

        if (data.success) {
            showToast(`集群"${clusterName}"已删除`, 'success');
            refreshClusterLists();
        } else {
            showToast('删除失败: ' + data.error, 'error');
        }
        hideLoading();
    } catch (error) {
        console.error('[loadClusterConfigs] 错误堆栈:', error.stack);
        hideLoading();
        showToast('请求失败: ' + error.message, 'error');
    }
}

// 切换安全配置字段显示
function toggleSecurityFields() {
    const protocol = document.getElementById('securityProtocol').value;
    const saslConfig = document.getElementById('saslConfig');
    const sslConfig = document.getElementById('sslConfig');

    saslConfig.style.display = (protocol === 'SASL_PLAINTEXT' || protocol === 'SASL_SSL') ? 'block' : 'none';
    sslConfig.style.display = (protocol === 'SSL' || protocol === 'SASL_SSL') ? 'block' : 'none';
}

// ==================== 监控图表 ====================
let chartInstances = {};

// ==================== 监控图表（实时 + 历史回看） ====================
var monitorChartInstances = {};   // 图表实例缓存，供实时增量更新
var monitorHours = 1;             // 时序图时间范围（小时）
var monitorStompClient = null;    // STOMP 客户端
var monitorRealtime = false;      // 实时推送开关

// 绑定时间范围按钮（只绑定一次，避免重复加载时累积监听器）
var monitorRangeBound = false;
function bindMonitorRangeButtons() {
    if (monitorRangeBound) return;
    monitorRangeBound = true;
    document.querySelectorAll('.range-btn').forEach(btn => {
        btn.addEventListener('click', () => {
            document.querySelectorAll('.range-btn').forEach(b => b.classList.remove('active'));
            btn.classList.add('active');
            monitorHours = parseInt(btn.getAttribute('data-hours')) || 1;
            loadTimeSeriesCharts(); // 仅刷新时序图
        });
    });
}

/** 加载监控图表数据 */
async function loadMonitorCharts() {
    try {
        bindMonitorRangeButtons();
        await ensureClustersLoaded();
        if (!hasEnabledClusters()) {
            ['statClusterCount','statTopicCount','statGroupCount','statTotalLag']
                .forEach(id => { const el = document.getElementById(id); if (el) el.textContent = '-'; });
            return;
        }
        showLoading();
        // 概览 / 消费者 Lag / 时序图并发请求，且各自捕获异常：
        // 避免某个较慢或失败的接口（如 consumer-lag）导致所有图表都不渲染。
        const overviewP = fetchWithTimeout(`${API_BASE}/${currentCluster}/monitor/overview`)
            .then(r => r.json())
            .catch(e => ({ success: false, error: String(e) }));
        const lagP = fetchWithTimeout(`${API_BASE}/${currentCluster}/monitor/consumer-lag`)
            .then(r => r.json())
            .catch(e => ({ success: false, error: String(e) }));
        const tsP = fetchTimeSeriesData().catch(e => { console.warn('加载时序图失败', e); return null; });

        const [overview, lagData, tsData] = await Promise.all([overviewP, lagP, tsP]);

        // 概览：统计卡片 + 节点状态分布 + Topic 分区排行
        if (overview && overview.success) {
            const d = overview.data || {};
            const elCluster = document.getElementById('statClusterCount');
            if (elCluster) elCluster.textContent = '1';
            const elTopic = document.getElementById('statTopicCount');
            if (elTopic) elTopic.textContent = d.topicCount || 0;
            const bStatus = d.brokerStatus || {};
            renderBrokerStatusChart(bStatus.online || 0, bStatus.offline || 0);
            renderTopicPartitionChart(d.topicPartitions || []);
        } else {
            console.warn('加载监控概览失败:', overview && overview.error);
        }

        // 消费者组：统计卡片 + Lag 柱状图
        if (lagData && lagData.success) {
            const groups = lagData.data || [];
            const elGroup = document.getElementById('statGroupCount');
            if (elGroup) elGroup.textContent = groups.length;
            let totalLag = 0;
            groups.forEach(g => totalLag += g.totalLag || 0);
            const elLag = document.getElementById('statTotalLag');
            if (elLag) elLag.textContent = totalLag >= 1000000
                ? (totalLag / 1000000).toFixed(1) + 'M' : totalLag >= 1000
                ? (totalLag / 1000).toFixed(1) + 'K' : totalLag;
            renderConsumerLagChart(groups);
        } else {
            console.warn('加载消费者组 Lag 失败:', lagData && lagData.error);
        }

        // 时序图（生产/消费速率）
        if (tsData) renderTimeSeriesCharts(tsData);
    } catch (e) {
        console.warn('加载监控图表失败', e);
    } finally {
        hideLoading();
    }
}

// 实时推送开关
function toggleRealtime(enabled) {
    monitorRealtime = enabled;
    const statusEl = document.getElementById('wsStatus');
    if (enabled) {
        connectMonitorWebSocket();
        if (statusEl) { statusEl.style.display = 'block'; statusEl.textContent = '正在连接实时推送…'; }
    } else {
        disconnectMonitorWebSocket();
        if (statusEl) { statusEl.style.display = 'none'; }
    }
}

// 建立 WebSocket 连接
function connectMonitorWebSocket() {
    if (!currentCluster || monitorStompClient) return;
    if (typeof SockJS === 'undefined' || typeof Stomp === 'undefined') {
        console.warn('SockJS/Stomp 未加载');
        return;
    }
    const socket = new SockJS('/ws-monitor');
    monitorStompClient = Stomp.over(socket);
    monitorStompClient.connect({}, function (frame) {
        const statusEl = document.getElementById('wsStatus');
        if (statusEl) statusEl.textContent = '● 实时推送已连接';
        monitorStompClient.subscribe('/topic/monitor/' + currentCluster, function (message) {
            try {
                const payload = JSON.parse(message.body);
                updateMonitorFromSnapshot(payload);
            } catch (e) { console.warn('实时消息解析失败', e); }
        });
    }, function (error) {
        const statusEl = document.getElementById('wsStatus');
        if (statusEl) statusEl.textContent = '✕ 实时推送连接失败，请手动刷新';
        console.warn('WebSocket 连接错误', error);
        monitorStompClient = null;
    });
}

// 断开 WebSocket
function disconnectMonitorWebSocket() {
    if (monitorStompClient) {
        try { monitorStompClient.disconnect(); } catch (e) {}
        monitorStompClient = null;
    }
}

// 根据实时快照增量更新图表与统计卡片
function updateMonitorFromSnapshot(payload) {
    const overview = payload.overview;
    const lag = payload.consumerLag;
    if (!overview || !overview.success) return;

    const d = overview.data;
    document.getElementById('statClusterCount').textContent = '1';
    document.getElementById('statTopicCount').textContent = d.topicCount || 0;

    let totalLag = 0;
    if (lag && lag.success) {
        totalLag = lag.data.reduce((s, g) => s + (g.totalLag || 0), 0);
        document.getElementById('statGroupCount').textContent = lag.data.length;
    }
    const elLag = document.getElementById('statTotalLag');
    if (elLag) elLag.textContent = totalLag >= 1000000
        ? (totalLag / 1000000).toFixed(1) + 'M' : totalLag >= 1000
        ? (totalLag / 1000).toFixed(1) + 'K' : totalLag;

    const bStatus = d.brokerStatus || {};
    renderBrokerStatusChart(bStatus.online || 0, bStatus.offline || 0);
    renderTopicPartitionChart(d.topicPartitions || []);
    if (lag && lag.success) renderConsumerLagChart(lag.data || []);

    // 时序图实时追加一个点
    appendTimeSeriesPoint();
}

function renderBrokerStatusChart(online, offline) {
    if (chartInstances.brokerStatus) chartInstances.brokerStatus.destroy();
    const ctx = document.getElementById('brokerStatusChart')?.getContext('2d');
    if (!ctx) return;
    chartInstances.brokerStatus = new Chart(ctx, {
        type: 'doughnut',
        data: {
            labels: ['在线', '离线'],
            datasets: [{
                data: [online, offline],
                backgroundColor: ['#10b981', '#ef4444'],
                borderWidth: 2,
                borderColor: '#fff'
            }]
        },
        options: {
            responsive: true, maintainAspectRatio: false,
            plugins: { legend: { position: 'bottom' } }
        }
    });
}

function renderTopicPartitionChart(topicPartitions) {
    if (chartInstances.topicPartition) chartInstances.topicPartition.destroy();
    const ctx = document.getElementById('topicPartitionChart')?.getContext('2d');
    if (!ctx) return;
    const labels = topicPartitions.map(t => t.name.length > 20 ? t.name.substring(0,18)+'..' : t.name);
    chartInstances.topicPartition = new Chart(ctx, {
        type: 'bar',
        data: {
            labels: labels,
            datasets: [{
                label: '分区数', data: topicPartitions.map(t => t.partitions),
                backgroundColor: '#6366f1', borderRadius: 4
            }]
        },
        options: {
            responsive: true, maintainAspectRatio: false,
            indexAxis: 'y',
            plugins: { legend: { display: false } },
            scales: { x: { beginAtZero: true, ticks: { precision: 0 } } }
        }
    });
}

function renderConsumerLagChart(groups) {
    if (chartInstances.consumerLag) chartInstances.consumerLag.destroy();
    const ctx = document.getElementById('consumerLagChart')?.getContext('2d');
    if (!ctx) return;
    const sorted = groups.slice().sort((a,b) => (b.totalLag||0)-(a.totalLag||0)).slice(0, 15);
    const labels = sorted.map(g => g.groupId.length > 25 ? g.groupId.substring(0,23)+'..' : g.groupId);
    chartInstances.consumerLag = new Chart(ctx, {
        type: 'bar',
        data: {
            labels: labels,
            datasets: [{
                label: 'Lag 积压量', data: sorted.map(g => g.totalLag),
                backgroundColor: sorted.map(g => (g.totalLag||0) > 10000 ? '#ef4444'
                    : (g.totalLag||0) > 1000 ? '#f59e0b' : '#10b981'),
                borderRadius: 4
            }]
        },
        options: {
            responsive: true, maintainAspectRatio: false,
            plugins: { legend: { display: false } },
            scales: {
                y: { beginAtZero: true, ticks: { callback: v => v>=1000000?(v/1000000).toFixed(1)+'M':v>=1000?(v/1000).toFixed(1)+'K':v } }
            }
        }
    });
}

// 实时模式下追加时序点（轻量刷新折线图，避免全量重拉）
async function appendTimeSeriesPoint() {
    if (!monitorRealtime) return;
    try {
        await loadTimeSeriesCharts();
    } catch (e) { console.warn('时序图追加失败', e); }
}

// ==================== 时间序列折线图 ====================
const LINE_COLORS = ['#6366f1','#10b981','#f59e0b','#ef4444','#8b5cf6','#06b6d4','#ec4899','#f97316'];

/** 监控图表：需要共用同一条时间轴的时序图定义 */
var MONITOR_TS_TYPES = [
    { type: 'topic_msg_rate', canvasId: 'topicMsgRateChart', title: 'Topic 生产速率（条/分钟）' },
    { type: 'group_msg_rate', canvasId: 'groupMsgRateChart', title: '消费者组消费速率（条/分钟）' }
];

/**
 * 拉取时序数据（一次请求取回全部指标，由后端返回统一时间轴）
 * 返回 { axis, seriesMap, truncated, errorMsg }
 */
async function fetchTimeSeriesData() {
    const typeNames = MONITOR_TS_TYPES.map(function (t) { return t.type; }).join(',');
    try {
        const res = await fetchWithTimeout(
            `${API_BASE}/${currentCluster}/monitor/timeseries/multi?types=${typeNames}&hours=${monitorHours}`);
        const data = await res.json();
        if (data && data.success && data.data) {
            return {
                axis: (Array.isArray(data.data.times) && data.data.times.length > 0) ? data.data.times : null,
                seriesMap: data.data.series || {},
                truncated: data.data.truncated || {},
                step: data.data.step || 1,
                errorMsg: null
            };
        }
        return { axis: null, seriesMap: {}, truncated: {}, step: 1,
                 errorMsg: (data && data.error) ? data.error : '接口返回异常' };
    } catch (e) {
        console.warn('加载速率时序图失败', e);
        return { axis: null, seriesMap: {}, truncated: {}, step: 1,
                 errorMsg: (e && e.message) ? e.message : '网络请求失败' };
    }
}

/** 渲染时序图（两图共用同一时间轴，无论成功失败都渲染以保证有提示） */
function renderTimeSeriesCharts(ts) {
    ts = ts || {};
    MONITOR_TS_TYPES.forEach(function (t) {
        const datasets = (ts.seriesMap || {})[t.type] || [];
        try {
            renderLineChart(t.canvasId, { times: ts.axis, datasets: datasets }, t.title, ts.errorMsg);
            setLineChartNote(t.canvasId,
                (ts.truncated && ts.truncated[t.type])
                    ? '仅显示活跃度最高的 ' + datasets.length + ' 个序列' +
                      (ts.step > 1 ? '，已按 ' + ts.step + ' 分钟聚合' : '')
                    : (ts.step > 1 ? '已按 ' + ts.step + ' 分钟聚合以提升渲染性能' : ''));
        } catch (e) {
            console.warn('渲染' + t.type + '图表失败', e);
        }
    });
}

/** 加载时序图（刷新 / 时间范围切换 / 实时推送调用） */
async function loadTimeSeriesCharts() {
    renderTimeSeriesCharts(await fetchTimeSeriesData());
}

/** 在图表卡片内显示补充说明（如序列被截断、已降采样） */
function setLineChartNote(canvasId, text) {
    const canvas = document.getElementById(canvasId);
    if (!canvas || !canvas.closest) return;
    const body = canvas.closest('.card-body');
    if (!body) return;
    let note = body.querySelector('.chart-note');
    if (!note) {
        note = document.createElement('div');
        note.className = 'chart-note text-muted';
        note.style.fontSize = '11px';
        note.style.marginTop = '4px';
        body.appendChild(note);
    }
    note.textContent = text || '';
    note.style.display = text ? 'block' : 'none';
}

/** 将序列值按统一时间轴对齐，缺失的时间点补 null */
function alignSeriesToAxis(axis, times, values) {
    if (!Array.isArray(times) || times.length === 0) {
        return Array.isArray(values) ? values : [];
    }
    const map = {};
    times.forEach(function (t, i) { map[t] = values[i]; });
    return axis.map(function (t) { return map[t] === undefined ? null : map[t]; });
}

/** 去掉指标键前缀（后端 metricKey 形如 topic-xxx / group-yyy，展示时更直观） */
function stripMetricKeyPrefix(label) {
    if (!label) return label;
    if (label.indexOf('topic-') === 0 || label.indexOf('group-') === 0) return label.substring(6);
    return label;
}

function renderLineChart(canvasId, data, title, errorMsg) {
    const key = 'line_' + canvasId;
    const canvas = document.getElementById(canvasId);
    if (!canvas) return;
    if (chartInstances[key]) {
        chartInstances[key].destroy();
        delete chartInstances[key];
    }
    const ctx = canvas.getContext('2d');
    if (!ctx) return;

    data = data || {};
    const rawDatasets = Array.isArray(data.datasets) ? data.datasets : [];
    const axis = (Array.isArray(data.times) && data.times.length > 0) ? data.times : null;

    const datasets = rawDatasets.map((ds, i) => ({
        label: stripMetricKeyPrefix(ds.label),
        data: axis ? alignSeriesToAxis(axis, ds.times, ds.values) : (ds.values || []),
        borderColor: LINE_COLORS[i % LINE_COLORS.length],
        backgroundColor: LINE_COLORS[i % LINE_COLORS.length] + '20',
        tension: 0.3, fill: false, pointRadius: 1, borderWidth: 2, spanGaps: true
    }));
    const labels = axis || (rawDatasets.length > 0 ? (rawDatasets[0].times || []) : []);

    // 统计数据有效性：区分「无采样点」与「有采样但全为 0」
    let hasAnyValue = false;
    let hasNonZero = false;
    datasets.forEach(function (ds) {
        (ds.data || []).forEach(function (v) {
            if (v !== null && v !== undefined) {
                hasAnyValue = true;
                if (v !== 0) hasNonZero = true;
            }
        });
    });
    const noData = datasets.length === 0 || !hasAnyValue;
    const allZero = !hasNonZero;

    if (noData || allZero) {
        // 空状态 / 加载失败占位，保证画布始终有提示
        const isGroup = canvasId === 'groupMsgRateChart';
        let msg;
        if (errorMsg) {
            const brief = String(errorMsg).length > 80
                ? String(errorMsg).substring(0, 80) + '…' : String(errorMsg);
            msg = '加载失败：' + brief;
        } else if (!noData) {
            msg = isGroup ? '近期消费速率为 0（无消费活动）' : '近期生产速率为 0（无生产活动）';
        } else {
            msg = isGroup
                ? '该时间范围内暂无消费速率采样数据（消费者组可能处于 Empty 状态，未提交 offset）'
                : '该时间范围内暂无生产速率采样数据（指标每分钟采集一次，请稍后刷新）';
        }
        chartInstances[key] = new Chart(ctx, {
            type: 'bar',
            data: { labels: [''], datasets: [{ label: 'no-data', data: [0], backgroundColor: '#e5e7eb' }] },
            options: {
                responsive: true, maintainAspectRatio: false,
                plugins: {
                    legend: { display: false },
                    title: { display: true, text: msg, color: '#9ca3af', font: { size: 13 }, padding: { top: 20 } }
                },
                scales: { x: { display: false }, y: { display: false } }
            }
        });
        return;
    }

    chartInstances[key] = new Chart(ctx, {
        type: 'line',
        data: { labels, datasets },
        options: {
            responsive: true, maintainAspectRatio: false,
            // 关闭动画并去掉数据点，显著降低大数据量下的渲染开销
            animation: false,
            interaction: { mode: 'index', intersect: false },
            elements: {
                point: { radius: 0, hoverRadius: 4, hitRadius: 6 },
                line: { borderWidth: 2 }
            },
            plugins: { legend: { position: 'bottom', labels: { boxWidth: 12, font: { size: 10 } } } },
            scales: {
                y: { beginAtZero: true },
                x: { ticks: { autoSkip: true, maxTicksLimit: 12, maxRotation: 0, font: { size: 10 } } }
            }
        }
    });
}

// ==================== 性能监控 ====================
var perfChartInstances = {};
var perfTimeRangeHours = 1;       // 图表时间范围（小时）
var perfLiveSnapshot = null;      // 最近一次实时指标值（后端无历史时用于兜底展示）
var perfAutoRefreshTimer = null;  // 自动刷新定时器
var PERF_AUTO_REFRESH_MS = 20000;

/**
 * 性能指标类型（供 4 张趋势图共用统一时间轴）
 * - produce_rate_total / consume_rate_total：消息写入/读取速率（条/分钟，由 offset 差值统计，每分钟采集）
 * - 其余为后端每 30 秒采集一次的性能指标
 */
var PERF_METRIC_TYPES = [
    'produce_rate_total', 'consume_rate_total', 'perf_latency_avg', 'perf_latency_max',
    'perf_io_ratio', 'perf_io_wait_ratio', 'perf_conn_count', 'perf_conn_rate'
];

// 时间范围切换
function onPerfTimeRangeChange() {
    var sel = document.getElementById('perfTimeRange');
    perfTimeRangeHours = sel ? parseInt(sel.value) : 1;
    loadPerfTrendCharts();
    loadPerfTimeSeriesCharts();
}

// 自动刷新开关（改走统一轮询：关闭时 stop，开启时新建/复用 poller 控制器）
function togglePerfAutoRefresh(enabled) {
    if (perfAutoRefreshTimer && typeof perfAutoRefreshTimer.stop === 'function') {
        perfAutoRefreshTimer.stop();
    }
    perfAutoRefreshTimer = null;
    if (enabled) {
        perfAutoRefreshTimer = kmPoll('perf', loadPerformanceMetrics, PERF_AUTO_REFRESH_MS);
    }
}

// 离开页面时清理定时器（stopAll 已在首个 beforeunload 统一调用）
window.addEventListener('beforeunload', function () {
    if (perfAutoRefreshTimer && typeof perfAutoRefreshTimer.stop === 'function') {
        perfAutoRefreshTimer.stop();
    }
});

// 加载性能指标
async function loadPerformanceMetrics() {
    var statsGrid = document.getElementById('perfStats');
    if (!statsGrid) return;

    try {
        await ensureClustersLoaded();
        if (!hasEnabledClusters()) {
            showNoEnabledClustersSimple('performance-section');
            return;
        }

        var res = await fetchWithTimeout(API_BASE + '/' + currentCluster + '/monitor/performance');
        var data = await res.json();
        if (!data.success) {
            updateStatCard('statBytesIn', '--', 'text-muted');
            updateStatCard('statBytesOut', '--', 'text-muted');
            updateStatCard('statReqRate', '--', 'text-muted');
            updateStatCard('statLatency', '--', 'text-muted');
            updateStatCard('statLatencyMax', '--', 'text-muted');
            updateStatCard('statIoWait', '--', 'text-muted');
            return;
        }

        var perf = data.data;
        // 消息写入/读取速率：基于 offset 差值统计（条/分钟），非 AdminClient 的 socket 流量
        var produceRate = perf.produceRateTotal || 0;
        var consumeRate = perf.consumeRateTotal || 0;
        var reqRate = perf.requestRate || 0;
        var latencyAvg = perf.requestLatencyAvg || 0;
        var latencyMax = perf.requestLatencyMax || 0;
        var ioWaitRatio = perf.ioWaitRatio || 0;

        // 更新统计卡片（io-ratio / io-wait-ratio 为 0~1 的比例值，展示时换算为百分比并截断到 100%）
        var ioWaitPct = perfRatioToPercent(ioWaitRatio);
        updateStatCard('statBytesIn', formatNumber(Math.round(produceRate)), 'text-success');
        updateStatCard('statBytesOut', formatNumber(Math.round(consumeRate)), 'text-primary');
        updateStatCard('statReqRate', formatNumber(Math.round(reqRate)), 'text-warning');
        updateStatCard('statLatency', latencyAvg.toFixed(1), 'text-danger');
        updateStatCard('statLatencyMax', latencyMax.toFixed(1), 'text-danger');
        updateStatCard('statIoWait', ioWaitPct.toFixed(1), ioWaitPct > 50 ? 'text-danger' : 'text-warning');

        // 记录实时值：后端尚无历史采样点时用它构造单点，避免图表空白
        perfLiveSnapshot = perf;
    } catch (e) {
        console.warn('加载性能指标失败', e);
    }

    // 趋势图（读写速率 / 延迟 / 连接与 IO，由后端统一时间轴驱动）
    loadPerfTrendCharts();
    // 时序图（消费者组 Lag / 节点健康度）
    loadPerfTimeSeriesCharts();
}

// 更新统计卡片
function updateStatCard(id, value, cls) {
    var el = document.getElementById(id);
    if (!el) return;
    var unit = '';
    // 消息写入/读取速率单位为「条/分钟」（基于 offset 差值统计）
    if (id === 'statBytesIn' || id === 'statBytesOut') unit = ' 条/分钟';
    else if (id === 'statReqRate') unit = ' req/s';
    else if (id === 'statLatency' || id === 'statLatencyMax') unit = ' ms';
    else if (id === 'statIoWait') unit = ' %';
    el.innerHTML = '<span class="' + cls + '">' + value + '</span>' + unit;
}

// 加载性能趋势数据（一次请求取回全部指标，后端返回统一时间轴）
async function loadPerfTrendCharts() {
    var trend = null;
    try {
        var res = await fetchWithTimeout(API_BASE + '/' + currentCluster
            + '/monitor/timeseries/multi?types=' + PERF_METRIC_TYPES.join(',')
            + '&hours=' + perfTimeRangeHours);
        var data = await res.json();
        if (data && data.success && data.data) {
            trend = { axis: data.data.times || [], series: data.data.series || {} };
        }
    } catch (e) {
        console.warn('加载性能趋势数据失败', e);
    }
    renderPerfTrendCharts(trend);
}

// 渲染性能趋势图（共用同一时间轴）
function renderPerfTrendCharts(trend) {
    var axis = (trend && trend.axis) ? trend.axis : [];
    var series = (trend && trend.series) || {};

    // 后端暂无历史采样点（应用刚启动）时用实时值构造单点，避免图表空白
    // 此处构造的是「值数组」，perfTrendValues() 会同时兼容两种形态
    if (axis.length === 0 && perfLiveSnapshot) {
        var p = perfLiveSnapshot;
        axis = [new Date().toLocaleTimeString('zh-CN', { hour12: false })];
        series = {
            produce_rate_total: [p.produceRateTotal || 0],
            consume_rate_total: [p.consumeRateTotal || 0],
            perf_latency_avg: [p.requestLatencyAvg || 0],
            perf_latency_max: [p.requestLatencyMax || 0],
            perf_io_ratio: [p.ioRatio || 0],
            perf_io_wait_ratio: [p.ioWaitRatio || 0],
            perf_conn_count: [p.connectionCount || 0],
            perf_conn_rate: [p.connectionCreationRate || 0]
        };
    }

    var produceRate = perfTrendValues(series, 'produce_rate_total');
    var consumeRate = perfTrendValues(series, 'consume_rate_total');
    var ioRatioPct = perfToPercent(perfTrendValues(series, 'perf_io_ratio'));
    var ioWaitPct = perfToPercent(perfTrendValues(series, 'perf_io_wait_ratio'));

    // 1. 读写速率对比（条/分钟）
    renderTrendLineChart('perfBytesChart', '条/分钟', axis, [
        { label: '写入（生产）', data: produceRate, color: '#10b981' },
        { label: '读取（消费）', data: consumeRate, color: '#6366f1' }
    ]);

    // 2. 请求延迟分布（平均 / 最大，ms）
    renderTrendLineChart('perfLatencyChart', '延迟 (ms)', axis, [
        { label: '平均延迟', data: perfTrendValues(series, 'perf_latency_avg'), color: '#ef4444' },
        { label: '最大延迟', data: perfTrendValues(series, 'perf_latency_max'), color: '#f59e0b' }
    ]);

    // 3. 连接与 IO 效率（双 Y 轴：左=百分比，右=连接数/速率）
    renderPerfEfficiencyChart(axis, ioRatioPct, ioWaitPct,
        perfTrendValues(series, 'perf_conn_count'),
        perfTrendValues(series, 'perf_conn_rate'));
}

/**
 * 取出某指标的值数组。
 * 后端 multi 接口返回的是「数据集数组」（单指标单序列，metricKey=cluster），
 * 形如 [{label:'cluster', values:[...]}]；同时兼容直接传入值数组的调用方。
 */
function perfTrendValues(series, type) {
    var ds = series ? series[type] : null;
    if (!Array.isArray(ds) || ds.length === 0) return [];
    if (ds[0] && typeof ds[0] === 'object' && Array.isArray(ds[0].values)) return ds[0].values;
    return ds;
}

// 0~1 比例 -> 百分比（Kafka 的 io-ratio/io-wait-ratio 偶尔会略大于 1，展示时按 100% 截断）
function perfRatioToPercent(v) {
    if (v === null || v === undefined) return null;
    return Math.min(100, Math.round(v * 100 * 100) / 100);
}

function perfToPercent(values) {
    return (values || []).map(function (v) { return perfRatioToPercent(v); });
}

// 加载时序图表（消费者组 Lag 积压趋势）
async function loadPerfTimeSeriesCharts() {
    await loadPerfLagChart();
}

// 消费者组 Lag 积压趋势（Top 10，阈值颜色告警）
async function loadPerfLagChart() {
    var canvas = document.getElementById('perfLagChart');
    if (!canvas) return;
    try {
        var res = await fetchWithTimeout(
            API_BASE + '/' + currentCluster + '/monitor/timeseries?type=consumer_lag&hours=' + perfTimeRangeHours);
        var data = await res.json();
        if (!data.success || !data.data) { renderEmptyChart('perfLagChart', '暂无 Lag 数据'); return; }

        var datasets = data.data.datasets || [];
        // 过滤出 group- 前缀（消费者组级别），按最新值排序取 Top 10
        var groups = datasets
            .filter(function(ds) { return ds.label && ds.label.indexOf('group-') === 0; })
            .map(function(ds) {
                var last = ds.values && ds.values.length > 0 ? ds.values[ds.values.length - 1] : 0;
                return { ds: ds, last: last };
            })
            .sort(function(a, b) { return b.last - a.last; })
            .slice(0, 10)
            .map(function(x) {
                return {
                    label: x.ds.label.replace('group-', ''),
                    data: x.ds.values,
                    borderColor: x.last > 10000 ? '#ef4444' : (x.last > 1000 ? '#f59e0b' : '#10b981'),
                    backgroundColor: x.last > 10000 ? '#ef4444' : (x.last > 1000 ? '#f59e0b' : '#10b981')
                };
            });

        var labels = (data.data.datasets[0] && data.data.datasets[0].times) || [];
        renderPerfTimeseriesChart('perfLagChart', 'Lag 积压量', labels, groups);
    } catch (e) {
        console.warn('加载 Lag 趋势失败', e);
        renderEmptyChart('perfLagChart', '加载失败');
    }
}

// 通用时序折线图渲染（复用 perfChartInstances 缓存，20s 链路走原地更新）
function renderPerfTimeseriesChart(canvasId, yLabel, labels, datasets) {
    var key = 'perf_' + canvasId;
    var cu = kmChartUtils();
    var canvas = document.getElementById(canvasId);
    if (!canvas) return;
    if (cu) cu.clearChartState(canvasId); // 上次若为占位，先恢复 canvas

    var ds = datasets.map(function(d) {
        return {
            label: d.label,
            data: d.data,
            borderColor: d.borderColor,
            backgroundColor: d.backgroundColor + '20',
            tension: 0.3,
            fill: false,
            pointRadius: 1,
            borderWidth: 2
        };
    });

    var config = {
        type: 'line',
        data: { labels: labels, datasets: ds },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            animation: false,
            plugins: {
                legend: { position: 'bottom', labels: { boxWidth: 12, font: { size: 9 } } }
            },
            scales: {
                y: {
                    beginAtZero: true,
                    title: { display: true, text: yLabel, font: { size: 10 } },
                    ticks: { font: { size: 9 } }
                },
                x: {
                    ticks: { font: { size: 9 }, maxRotation: 45, maxTicksLimit: 10 }
                }
            }
        }
    };
    if (cu) {
        cu.upsertChart(canvasId, config, perfChartInstances, key);
        return;
    }
    // 兼容桥未就绪兜底：保持原 destroy+new 语义
    if (perfChartInstances[key]) perfChartInstances[key].destroy();
    perfChartInstances[key] = new Chart(canvas.getContext('2d'), config);
}

// 空 / 错误占位：改走 DOM 占位 + canvas aria-label，不再伪造一张空 Chart
function renderEmptyChart(canvasId, message) {
    var cu = kmChartUtils();
    if (cu) {
        var kind = /失败|错误/.test(message || '') ? 'error' : 'empty';
        cu.renderChartState(canvasId, kind, message);
        return;
    }
    // 兼容桥未就绪兜底：保持原逻辑
    var key = 'perf_' + canvasId;
    if (perfChartInstances[key]) perfChartInstances[key].destroy();
    var ctx = document.getElementById(canvasId);
    if (!ctx) return;
    ctx = ctx.getContext('2d');
    perfChartInstances[key] = new Chart(ctx, {
        type: 'line',
        data: { labels: [], datasets: [] },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: { display: false },
                title: { display: true, text: message, color: '#6b7280', font: { size: 12 } }
            },
            scales: { x: { display: false }, y: { display: false } }
        }
    });
}

// 性能趋势折线图（统一时间轴；20s 链路走原地更新，不再 destroy+new）
function renderTrendLineChart(canvasId, yLabel, labels, datasets) {
    var key = 'perf_' + canvasId;
    var cu = kmChartUtils();
    var canvas = document.getElementById(canvasId);
    if (!canvas) return;
    var ctx = canvas.getContext('2d');
    if (!ctx) return;
    if (cu) cu.clearChartState(canvasId);

    var ds = datasets.map(function(d) {
        return {
            label: d.label,
            data: d.data,
            borderColor: d.color,
            backgroundColor: d.color + '20',
            tension: 0.3,
            fill: false,
            borderWidth: 2,
            pointRadius: 0,
            pointHoverRadius: 4,
            spanGaps: true
        };
    });

    var config = {
        type: 'line',
        data: { labels: labels, datasets: ds },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            animation: false,
            interaction: { mode: 'index', intersect: false },
            plugins: {
                legend: { position: 'top', labels: { boxWidth: 12, font: { size: 10 } } }
            },
            scales: {
                y: {
                    beginAtZero: true,
                    title: { display: true, text: yLabel, font: { size: 10 } },
                    ticks: { font: { size: 9 } }
                },
                x: {
                    ticks: { font: { size: 9 }, maxRotation: 0, maxTicksLimit: 10, autoSkip: true }
                }
            }
        }
    };
    if (cu) {
        cu.upsertChart(canvasId, config, perfChartInstances, key);
        return;
    }
    // 兼容桥未就绪兜底：保持原 destroy+new 语义
    if (perfChartInstances[key]) {
        perfChartInstances[key].destroy();
        delete perfChartInstances[key];
    }
    perfChartInstances[key] = new Chart(ctx, config);
}

// 连接与 IO 效率趋势图（双 Y 轴：左=百分比，右=连接数/速率，避免不同量纲混画）
function renderPerfEfficiencyChart(labels, ioRatioPct, ioWaitPct, connCount, connRate) {
    var canvasId = 'perfConnectionChart';
    var key = 'perf_' + canvasId;
    if (perfChartInstances[key]) {
        perfChartInstances[key].destroy();
        delete perfChartInstances[key];
    }
    var canvas = document.getElementById(canvasId);
    if (!canvas) return;
    var ctx = canvas.getContext('2d');
    if (!ctx) return;

    function dataset(label, data, color, axisId, dashed) {
        return {
            label: label,
            data: data,
            borderColor: color,
            backgroundColor: color + '20',
            yAxisID: axisId,
            tension: 0.3,
            fill: false,
            borderWidth: 2,
            borderDash: dashed ? [5, 3] : [],
            pointRadius: 0,
            pointHoverRadius: 4,
            spanGaps: true
        };
    }

    perfChartInstances[key] = new Chart(ctx, {
        type: 'line',
        data: {
            labels: labels,
            datasets: [
                dataset('IO使用率 (%)', ioRatioPct, '#6366f1', 'y', false),
                dataset('IO等待率 (%)', ioWaitPct, '#ef4444', 'y', false),
                dataset('连接数', connCount, '#10b981', 'y1', true),
                dataset('连接创建速率 (/s)', connRate, '#f59e0b', 'y1', true)
            ]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            animation: false,
            interaction: { mode: 'index', intersect: false },
            plugins: {
                legend: { position: 'top', labels: { boxWidth: 12, font: { size: 9 } } }
            },
            scales: {
                y: {
                    position: 'left',
                    beginAtZero: true,
                    title: { display: true, text: '百分比 (%)', font: { size: 9 } },
                    ticks: { font: { size: 9 }, callback: function (v) { return v + '%'; } }
                },
                y1: {
                    position: 'right',
                    beginAtZero: true,
                    grid: { drawOnChartArea: false },
                    title: { display: true, text: '连接数 / 速率', font: { size: 9 } },
                    ticks: { font: { size: 9 } }
                },
                x: {
                    ticks: { font: { size: 9 }, maxRotation: 0, maxTicksLimit: 10, autoSkip: true }
                }
            }
        }
    });
}

// 简单版的"无可用集群"提示
function showNoEnabledClustersSimple(sectionId) {
    var section = document.getElementById(sectionId);
    if (!section) return;
    var statsGrid = section.querySelector('.stats-grid');
    if (statsGrid) {
        statsGrid.innerHTML = '<div class="text-center py-5 w-100"><i class="bi bi-exclamation-triangle text-muted" style="font-size:2rem;"></i><p class="text-muted mt-2 mb-0">没有可用的集群，请先在集群配置中添加并启用集群</p></div>';
    }
    var chartsRow = section.querySelector('.row.g-4');
    if (chartsRow) chartsRow.innerHTML = '';
}

// ==================== Topic / 消费者组 拓扑图 ====================
var topologyData = null;

function topoSetText(id, value) {
    var el = document.getElementById(id);
    if (el) el.textContent = value;
}

function topoLagClass(lag) {
    lag = lag || 0;
    return lag > 1000 ? 'topo-lag-danger' : lag > 0 ? 'topo-lag-warn' : 'topo-lag-ok';
}

function topoEdgeClass(lag) {
    lag = lag || 0;
    return lag > 1000 ? 'edge-danger' : lag > 0 ? 'edge-warn' : 'edge-ok';
}

/** 分区列表压缩展示： [0,1,2,5] -> "p0-p2, p5" */
function topoFormatPartitions(parts) {
    if (!parts || parts.length === 0) return '-';
    var sorted = parts.slice().sort(function (a, b) { return a - b; });
    var ranges = [];
    var start = sorted[0], prev = sorted[0];
    for (var i = 1; i < sorted.length; i++) {
        if (sorted[i] === prev + 1) { prev = sorted[i]; continue; }
        ranges.push(start === prev ? 'p' + start : 'p' + start + '-p' + prev);
        start = prev = sorted[i];
    }
    ranges.push(start === prev ? 'p' + start : 'p' + start + '-p' + prev);
    if (ranges.length > 3) {
        return ranges.slice(0, 3).join(', ') + ' …(+' + (ranges.length - 3) + ')';
    }
    return ranges.join(', ');
}

/** 加载拓扑数据 */
async function loadTopology() {
    var canvas = document.getElementById('topoCanvas');
    if (!canvas) return;
    try {
        await ensureClustersLoaded();
        if (!hasEnabledClusters()) {
            canvas.innerHTML = '<div class="empty-state"><i class="bi bi-diagram-2"></i>' +
                '<h5>无可用集群</h5><p class="text-muted">请先在「集群配置」页面添加并启用集群</p></div>';
            ['statTopoTopicCount', 'statTopoGroupCount', 'statTopoLinkCount', 'statTopoTotalLag']
                .forEach(function (id) { topoSetText(id, '-'); });
            return;
        }
        showLoading();
        var res = await fetchWithTimeout(API_BASE + '/' + currentCluster + '/topology');
        var data = await res.json();
        hideLoading();
        if (!data.success) {
            showToast('加载拓扑图失败: ' + data.error, 'error');
            return;
        }
        topologyData = data.data || {};
        var st = topologyData.stats || {};
        topoSetText('topoClusterName', currentCluster);
        topoSetText('statTopoTopicCount', st.topicCount || 0);
        topoSetText('statTopoGroupCount', st.groupCount || 0);
        topoSetText('statTopoLinkCount', st.linkCount || 0);
        topoSetText('statTopoTotalLag', formatNumber(st.totalLag || 0));
        renderTopology();
    } catch (e) {
        hideLoading();
        console.warn('加载拓扑图失败', e);
        showToast('请求失败: ' + e.message, 'error');
    }
}

/** 构建 Topic 节点（unsubscribed=true 表示没有任何消费者组订阅，灰化并标注） */
function topoBuildTopicNode(t, unsubscribed) {
    var el = document.createElement('div');
    el.className = 'topo-node topo-node-topic' + (unsubscribed ? ' topo-node-unsub' : '');
    el.setAttribute('data-topic', t.name);
    el.innerHTML =
        '<div class="topo-node-title"><i class="bi bi-collection"></i>' +
        '<span class="topo-name" title="' + escapeHtml(t.name) + '">' + escapeHtml(t.name) + '</span>' +
        (t.internal ? '<span class="badge badge-secondary ms-1">内部</span>' : '') +
        '</div>' +
        '<div class="topo-node-meta">分区 <b>' + (t.partitionCount || 0) + '</b>' +
        ' · 总偏移量 <b>' + formatNumber(t.totalOffset || 0) + '</b>' +
        (unsubscribed ? '<span class="topo-unsub-tag">无消费者</span>' : '') +
        '</div>';
    return el;
}

/** 构建消费者组节点 */
function topoBuildGroupNode(g, groupLinks) {
    var el = document.createElement('div');
    el.className = 'topo-node topo-node-group';
    el.setAttribute('data-group', g.groupId);

    var rows = (groupLinks || []).slice().sort(function (a, b) {
        return (b.lag || 0) - (a.lag || 0);
    });
    var MAX_ROWS = 4;

    var listHtml = rows.slice(0, MAX_ROWS).map(function (l) {
        var tip = l.topic + '｜消费分区: ' + topoFormatPartitions(l.partitions) +
            '｜总偏移量: ' + formatNumber(l.totalOffset) +
            '｜消费的偏移量: ' + formatNumber(l.committedOffset) +
            '｜未消费的偏移量: ' + formatNumber(l.lag);
        var partsText = (l.partitions && l.partitions.length > 4)
            ? ('p' + l.partitions[0] + '…（' + l.partitions.length + '个分区）')
            : topoFormatPartitions(l.partitions);
        return '<div class="topo-topic-row" title="' + escapeHtml(tip) + '">' +
            '<span class="topo-topic-row-name">' + escapeHtml(l.topic) + '</span>' +
            '<span class="topo-topic-row-parts">' + escapeHtml(partsText) + '</span>' +
            '<span class="topo-lag ' + topoLagClass(l.lag) + '">' + formatNumber(l.lag || 0) + '</span>' +
            '</div>';
    }).join('');

    if (rows.length > MAX_ROWS) {
        listHtml += '<div class="topo-topic-more">+ 还有 ' + (rows.length - MAX_ROWS) + ' 个 Topic</div>';
    }

    el.innerHTML =
        '<div class="topo-node-title"><i class="bi bi-people"></i>' +
        '<span class="topo-name" title="' + escapeHtml(g.groupId) + '">' + escapeHtml(g.groupId) + '</span>' +
        '<span class="badge badge-' + getStateColor(g.state) + ' ms-1">' + escapeHtml(g.state || 'UNKNOWN') + '</span>' +
        '</div>' +
        '<div class="topo-node-meta">成员 <b>' + (g.memberCount || 0) + '</b>' +
        ' · Topic <b>' + (g.topicCount || 0) + '</b>' +
        ' · 消费分区 <b>' + (g.partitionCount || 0) + '</b></div>' +
        '<div class="topo-metrics">' +
        '<div class="topo-metric"><span>总偏移量</span><b>' + formatNumber(g.totalOffset || 0) + '</b></div>' +
        '<div class="topo-metric"><span>消费的偏移量</span><b>' + formatNumber(g.committedOffset || 0) + '</b></div>' +
        '<div class="topo-metric"><span>未消费的偏移量</span><b class="' + topoLagClass(g.lag) + '">' + formatNumber(g.lag || 0) + '</b></div>' +
        '</div>' +
        (listHtml ? '<div class="topo-topic-list">' + listHtml + '</div>' : '');

    if ((g.topicCount || 0) === 0) {
        var hint = document.createElement('div');
        hint.className = 'topo-noconsume';
        hint.innerHTML = '<i class="bi bi-info-circle me-1"></i>当前未消费任何 Topic（可能处于 Empty 状态）';
        el.appendChild(hint);
    }
    return el;
}

/** 渲染拓扑图（节点 + 贝塞尔连线 + 悬浮高亮） */
function renderTopology() {
    var canvas = document.getElementById('topoCanvas');
    if (!canvas || !topologyData) return;

    var searchEl = document.getElementById('topoSearch');
    var lagOnlyEl = document.getElementById('topoLagOnly');
    var search = searchEl ? searchEl.value.trim().toLowerCase() : '';
    var lagOnly = !!(lagOnlyEl && lagOnlyEl.checked);

    var allLinks = topologyData.links || [];
    var topics = (topologyData.topics || []).slice();
    var groups = (topologyData.groups || []).slice();
    var links = allLinks.slice();

    // 邻接表
    var linkByTopic = {}, linkByGroup = {};
    allLinks.forEach(function (l) {
        (linkByTopic[l.topic] = linkByTopic[l.topic] || []).push(l);
        (linkByGroup[l.group] = linkByGroup[l.group] || []).push(l);
    });

    // 补齐：消费者组消费但未出现在 Topic 列表中的主题（如内部 Topic），避免连线丢失
    var knownTopic = {};
    topics.forEach(function (t) { knownTopic[t.name] = 1; });
    allLinks.forEach(function (l) {
        if (!knownTopic[l.topic]) {
            knownTopic[l.topic] = 1;
            topics.push({
                name: l.topic,
                internal: true,
                partitionCount: l.partitionCount || 0,
                totalOffset: l.totalOffset || 0
            });
        }
    });

    // 筛选：仅显示有积压
    if (lagOnly) {
        groups = groups.filter(function (g) { return (g.lag || 0) > 0; });
        links = links.filter(function (l) { return (l.lag || 0) > 0; });
        var usedTopics = {};
        links.forEach(function (l) { usedTopics[l.topic] = 1; });
        topics = topics.filter(function (t) { return usedTopics[t.name]; });
    }

    // 筛选：关键字（命中节点及其关联节点一起保留）
    if (search) {
        var keepT = {}, keepG = {};
        topics.forEach(function (t) { if (t.name.toLowerCase().indexOf(search) >= 0) keepT[t.name] = 1; });
        groups.forEach(function (g) { if (g.groupId.toLowerCase().indexOf(search) >= 0) keepG[g.groupId] = 1; });
        Object.keys(keepG).forEach(function (gid) {
            (linkByGroup[gid] || []).forEach(function (l) { keepT[l.topic] = 1; });
        });
        Object.keys(keepT).forEach(function (tn) {
            (linkByTopic[tn] || []).forEach(function (l) { keepG[l.group] = 1; });
        });
        topics = topics.filter(function (t) { return keepT[t.name]; });
        groups = groups.filter(function (g) { return keepG[g.groupId]; });
        links = links.filter(function (l) { return keepT[l.topic] && keepG[l.group]; });
    }

    topoSetText('topoLeftCount', topics.length);
    topoSetText('topoRightCount', groups.length);

    if (topics.length === 0 && groups.length === 0) {
        canvas.innerHTML = '<div class="empty-state"><i class="bi bi-diagram-2"></i>' +
            '<h5>暂无拓扑数据</h5><p class="text-muted">当前筛选条件下没有可展示的 Topic 或消费者组</p></div>';
        return;
    }

    // 消费者组按 Topic 重心排序，减少连线交叉
    var topicIndex = {};
    topics.forEach(function (t, i) { topicIndex[t.name] = i; });
    groups.forEach(function (g) {
        var sum = 0, cnt = 0;
        (g.topics || []).forEach(function (td) {
            if (topicIndex[td.topic] !== undefined) { sum += topicIndex[td.topic]; cnt++; }
        });
        g._bary = cnt > 0 ? sum / cnt : topics.length;
    });
    groups.sort(function (a, b) {
        if (a._bary !== b._bary) return a._bary - b._bary;
        return (b.lag || 0) - (a.lag || 0);
    });

    // 重建 DOM
    canvas.innerHTML = '';
    var SVG_NS = 'http://www.w3.org/2000/svg';
    var svg = document.createElementNS(SVG_NS, 'svg');
    svg.setAttribute('class', 'topo-svg');
    canvas.appendChild(svg);

    var leftCol = document.createElement('div');
    leftCol.className = 'topo-col topo-col-left';
    var midCol = document.createElement('div');
    midCol.className = 'topo-mid';
    var rightCol = document.createElement('div');
    rightCol.className = 'topo-col topo-col-right';
    canvas.appendChild(leftCol);
    canvas.appendChild(midCol);
    canvas.appendChild(rightCol);

    // 排序：被订阅的 Topic 在前、未被订阅的在后（配合紧凑布局，让有连线的节点相邻、连线更短更清晰）
    var subscribedTopic = {};
    allLinks.forEach(function (l) { subscribedTopic[l.topic] = 1; });
    topics.sort(function (a, b) {
        return (subscribedTopic[a.name] ? 0 : 1) - (subscribedTopic[b.name] ? 0 : 1);
    });

    var topicNodeEls = {}, groupNodeEls = {};
    var unsubDividerAdded = false;
    var subscribedCount = topics.filter(function (t) { return subscribedTopic[t.name]; }).length;
    topics.forEach(function (t) {
        var unsubscribed = !subscribedTopic[t.name];
        // 在"未被订阅"分组前插入分隔标题（仅当存在被订阅的 Topic 时才需要分隔）
        if (unsubscribed && !unsubDividerAdded && subscribedCount > 0) {
            var divider = document.createElement('div');
            divider.className = 'topo-divider';
            divider.textContent = '未被订阅的 Topic';
            leftCol.appendChild(divider);
            unsubDividerAdded = true;
        }
        var el = topoBuildTopicNode(t, unsubscribed);
        leftCol.appendChild(el);
        topicNodeEls[t.name] = el;
    });
    groups.forEach(function (g) {
        var el = topoBuildGroupNode(g, linkByGroup[g.groupId] || []);
        rightCol.appendChild(el);
        groupNodeEls[g.groupId] = el;
    });

    // SVG 尺寸与 canvas 一致
    var width = Math.max(canvas.scrollWidth, canvas.clientWidth);
    var height = Math.max(canvas.scrollHeight, canvas.clientHeight);
    svg.setAttribute('width', width);
    svg.setAttribute('height', height);
    svg.setAttribute('viewBox', '0 0 ' + width + ' ' + height);

    // 连线
    var edgeEls = [];
    links.forEach(function (l) {
        var a = topicNodeEls[l.topic], b = groupNodeEls[l.group];
        if (!a || !b) return;
        var x1 = a.offsetLeft + a.offsetWidth;
        var y1 = a.offsetTop + a.offsetHeight / 2;
        var x2 = b.offsetLeft;
        var y2 = b.offsetTop + b.offsetHeight / 2;
        var dx = Math.max(30, (x2 - x1) * 0.5);

        var path = document.createElementNS(SVG_NS, 'path');
        path.setAttribute('d', 'M' + x1 + ',' + y1 +
            ' C' + (x1 + dx) + ',' + y1 + ' ' + (x2 - dx) + ',' + y2 + ' ' + x2 + ',' + y2);
        path.setAttribute('class', 'topo-edge ' + topoEdgeClass(l.lag));
        path.setAttribute('data-topic', l.topic);
        path.setAttribute('data-group', l.group);

        var title = document.createElementNS(SVG_NS, 'title');
        title.textContent = l.topic + ' → ' + l.group +
            '｜消费分区: ' + topoFormatPartitions(l.partitions) +
            '｜总偏移量: ' + formatNumber(l.totalOffset) +
            '｜消费的偏移量: ' + formatNumber(l.committedOffset) +
            '｜未消费的偏移量: ' + formatNumber(l.lag);
        path.appendChild(title);

        svg.appendChild(path);
        edgeEls.push(path);
    });

    // 悬浮高亮
    var nodeEls = [];
    Object.keys(topicNodeEls).forEach(function (k) { nodeEls.push(topicNodeEls[k]); });
    Object.keys(groupNodeEls).forEach(function (k) { nodeEls.push(groupNodeEls[k]); });

    var topicPartners = {}, groupPartners = {};
    links.forEach(function (l) {
        (topicPartners[l.topic] = topicPartners[l.topic] || {})[l.group] = 1;
        (groupPartners[l.group] = groupPartners[l.group] || {})[l.topic] = 1;
    });

    function clearFocus() {
        nodeEls.forEach(function (n) { n.classList.remove('dim', 'hl'); });
        edgeEls.forEach(function (p) { p.classList.remove('dim', 'hl'); });
    }

    function focusTopic(name) {
        var partners = topicPartners[name] || {};
        edgeEls.forEach(function (p) {
            var on = p.getAttribute('data-topic') === name;
            p.classList.toggle('hl', on);
            p.classList.toggle('dim', !on);
        });
        nodeEls.forEach(function (n) {
            var t = n.getAttribute('data-topic');
            var g = n.getAttribute('data-group');
            var on = (t === name) || (g && partners[g]);
            n.classList.toggle('hl', on);
            n.classList.toggle('dim', !on);
        });
    }

    function focusGroup(name) {
        var partners = groupPartners[name] || {};
        edgeEls.forEach(function (p) {
            var on = p.getAttribute('data-group') === name;
            p.classList.toggle('hl', on);
            p.classList.toggle('dim', !on);
        });
        nodeEls.forEach(function (n) {
            var t = n.getAttribute('data-topic');
            var g = n.getAttribute('data-group');
            var on = (g === name) || (t && partners[t]);
            n.classList.toggle('hl', on);
            n.classList.toggle('dim', !on);
        });
    }

    Object.keys(topicNodeEls).forEach(function (name) {
        topicNodeEls[name].addEventListener('mouseenter', function () { focusTopic(name); });
    });
    Object.keys(groupNodeEls).forEach(function (name) {
        groupNodeEls[name].addEventListener('mouseenter', function () { focusGroup(name); });
    });
    // 用属性赋值避免重复渲染时累积监听器
    canvas.onmouseleave = clearFocus;
}

// 窗口尺寸变化时重绘拓扑（防抖）
var topoResizeTimer = null;
window.addEventListener('resize', function () {
    if (!topologyData || !document.getElementById('topoCanvas')) return;
    if (topoResizeTimer) clearTimeout(topoResizeTimer);
    topoResizeTimer = setTimeout(function () { renderTopology(); }, 200);
});

// ==================== 集群总览：二级页签（总览 / 节点 / 拓扑） ====================
const CLUSTER_TAB_KEY = 'kafkaMonitorClusterTab';
const CLUSTER_TABS = ['summary', 'nodes'];
let currentClusterTab = 'summary';
let clusterTabLoaded = {};

/** 读取初始页签：URL ?tab= 优先，其次 localStorage，最后默认 summary */
function resolveInitialClusterTab() {
    var t = null;
    try {
        t = new URLSearchParams(window.location.search).get('tab');
    } catch (e) { /* ignore */ }
    if (!t || CLUSTER_TABS.indexOf(t) < 0) {
        t = localStorage.getItem(CLUSTER_TAB_KEY);
    }
    return (t && CLUSTER_TABS.indexOf(t) >= 0) ? t : 'summary';
}

/** 切换页签（force=true 时强制重新拉取数据） */
async function switchClusterTab(tab, force) {
    if (CLUSTER_TABS.indexOf(tab) < 0) tab = 'summary';
    currentClusterTab = tab;

    document.querySelectorAll('.cluster-tab').forEach(function (el) {
        el.classList.toggle('active', el.getAttribute('data-tab') === tab);
    });
    CLUSTER_TABS.forEach(function (t) {
        var panel = document.getElementById('tab-' + t);
        if (panel) panel.style.display = (t === tab) ? '' : 'none';
    });

    // 记忆页签 + 同步到 URL（便于刷新/分享）
    localStorage.setItem(CLUSTER_TAB_KEY, tab);
    try {
        var url = new URL(window.location.href);
        url.searchParams.set('tab', tab);
        window.history.replaceState(null, '', url.pathname + url.search);
    } catch (e) { /* ignore */ }

    if (!force && clusterTabLoaded[tab]) return;
    await loadClusterTab(tab);
}

/** 页签数据懒加载 */
async function loadClusterTab(tab) {
    try {
        if (tab === 'summary') {
            if (typeof loadOverview === 'function') await loadOverview();
        } else if (tab === 'nodes') {
            await loadBrokers();
        }
        clusterTabLoaded[tab] = true;
    } catch (e) {
        console.warn('加载集群总览页签失败:', tab, e);
    }
}

/** 刷新当前页签（自动刷新与「刷新」按钮共用） */
function refreshActiveClusterTab() {
    loadClusterTab(currentClusterTab || 'summary');
}

/** 页面初始化：定位初始页签并加载 */
function initClusterTabs() {
    clusterTabLoaded = {};
    return switchClusterTab(resolveInitialClusterTab(), true);
}

// ==================== Topic 生产者监控 ====================
var producerData = null;
var producerTimeRangeHours = 1;
var producerAutoRefreshTimer = null;
var PRODUCER_AUTO_REFRESH_MS = 20000;
var producerChartInstances = {};

// 时间范围切换
function onProducerTimeRangeChange() {
    var sel = document.getElementById('producerTimeRange');
    producerTimeRangeHours = sel ? (parseInt(sel.value) || 1) : 1;
    loadProducers();
}

// 自动刷新开关（改走统一轮询）
function toggleProducerAutoRefresh(enabled) {
    if (producerAutoRefreshTimer && typeof producerAutoRefreshTimer.stop === 'function') {
        producerAutoRefreshTimer.stop();
    }
    producerAutoRefreshTimer = null;
    if (enabled) {
        producerAutoRefreshTimer = kmPoll('producers', loadProducers, PRODUCER_AUTO_REFRESH_MS);
    }
}

// 离开页面时清理定时器（stopAll 已在首个 beforeunload 统一调用）
window.addEventListener('beforeunload', function () {
    if (producerAutoRefreshTimer && typeof producerAutoRefreshTimer.stop === 'function') {
        producerAutoRefreshTimer.stop();
    }
});

function setProducerText(id, value) {
    var el = document.getElementById(id);
    if (el) el.textContent = value;
}

/** 加载生产者监控数据 */
async function loadProducers() {
    var tbody = document.querySelector('#producersTable tbody');
    if (!tbody) return;
    try {
        await ensureClustersLoaded();
        if (!hasEnabledClusters()) {
            tbody.innerHTML = '<tr><td colspan="9" class="text-center py-5"><div class="empty-state">' +
                '<i class="bi bi-send-check"></i><h5>无可用集群</h5>' +
                '<p class="text-muted">请先在「集群配置」页面添加并启用集群</p></div></td></tr>';
            return;
        }
        showLoading();
        // 概览（速率/总量）与趋势图并发请求
        var trendPromise = loadProducerTrendChart();
        var res = await fetchWithTimeout(API_BASE + '/' + currentCluster
            + '/producers?minutes=' + (producerTimeRangeHours * 60));
        var data = await res.json();
        if (!data.success) {
            hideLoading();
            showToast('加载生产者监控失败: ' + data.error, 'error');
            return;
        }
        producerData = data.data || {};
        var st = producerData.stats || {};
        setProducerText('statProducerTopicCount', st.topicCount || 0);
        setProducerText('statProducerActiveCount', st.activeTopicCount || 0);
        setProducerText('statProducerTotalRate', formatNumber(st.totalRate || 0));
        setProducerText('statProducerTotalMessages', formatNumber(st.totalMessages || 0));

        renderProducersTable();
        renderProducerRankChart();
        await trendPromise;
        hideLoading();
    } catch (e) {
        hideLoading();
        console.warn('加载生产者监控失败', e);
        showToast('请求失败: ' + e.message, 'error');
    }
}

/** 渲染 Topic 明细表格 */
function renderProducersTable() {
    var tbody = document.querySelector('#producersTable tbody');
    if (!tbody || !producerData) return;

    var searchEl = document.getElementById('producerSearch');
    var search = searchEl ? searchEl.value.trim().toLowerCase() : '';
    var topics = producerData.topics || [];
    if (search) {
        topics = topics.filter(function (t) { return t.name.toLowerCase().indexOf(search) >= 0; });
    }

    if (topics.length === 0) {
        tbody.innerHTML = '<tr><td colspan="9" class="text-center py-5"><div class="empty-state">' +
            '<i class="bi bi-inbox"></i><h5>暂无数据</h5>' +
            '<p class="text-muted">当前集群没有匹配的 Topic</p></div></td></tr>';
        return;
    }

    var html = '';
    topics.forEach(function (t) {
        html += '<tr>';
        html += '<td><span class="topic-name">' + escapeHtml(t.name) + '</span>' +
            (t.internal ? '<span class="badge badge-secondary ms-2">内部</span>' : '') + '</td>';
        html += '<td>' + (t.partitionCount || 0) + '</td>';
        html += '<td>' + formatNumber(t.totalMessages || 0) + '</td>';
        html += '<td class="' + ((t.latestRate || 0) > 0 ? 'text-success fw-bold' : 'text-muted') + '">' +
            formatNumber(t.latestRate || 0) + '</td>';
        html += '<td>' + formatNumber(t.avgRate || 0) + '</td>';
        html += '<td>' + formatNumber(t.recentAdded || 0) + '</td>';
        html += '<td><small>' + (t.lastActiveAt ? escapeHtml(t.lastActiveAt)
            : '<span class="text-muted">-</span>') + '</small></td>';
        html += '<td>' + (t.active ? '<span class="badge badge-success">生产中</span>'
            : '<span class="badge badge-secondary">空闲</span>') + '</td>';
        html += '<td><div class="action-buttons">' +
            '<button class="btn-info-action" onclick="viewTopicProducers(\'' + escapeHtml(t.name) + '\')">' +
            '<i class="bi bi-send-check"></i> 生产者</button></div></td>';
        html += '</tr>';
    });
    tbody.innerHTML = html;
}

/** 生产速率排行（横向柱状图） */
function renderProducerRankChart() {
    var canvasId = 'producerRankChart';
    if (producerChartInstances[canvasId]) {
        producerChartInstances[canvasId].destroy();
        delete producerChartInstances[canvasId];
    }
    var canvas = document.getElementById(canvasId);
    if (!canvas) return;
    var ctx = canvas.getContext('2d');
    if (!ctx) return;

    var topics = (producerData && producerData.topics) ? producerData.topics.slice(0, 10) : [];
    var hasRate = topics.some(function (t) { return (t.latestRate || 0) > 0; });

    if (topics.length === 0 || !hasRate) {
        producerChartInstances[canvasId] = new Chart(ctx, {
            type: 'bar',
            data: { labels: [''], datasets: [{ label: 'no-data', data: [0], backgroundColor: '#e5e7eb' }] },
            options: {
                responsive: true, maintainAspectRatio: false,
                plugins: {
                    legend: { display: false },
                    title: { display: true, text: '暂无生产速率数据（指标每分钟采集一次，请稍后刷新）',
                             color: '#9ca3af', font: { size: 12 }, padding: { top: 20 } }
                },
                scales: { x: { display: false }, y: { display: false } }
            }
        });
        return;
    }

    producerChartInstances[canvasId] = new Chart(ctx, {
        type: 'bar',
        data: {
            labels: topics.map(function (t) {
                return t.name.length > 22 ? t.name.substring(0, 20) + '..' : t.name;
            }),
            datasets: [{
                label: '最新速率 (条/分钟)',
                data: topics.map(function (t) { return t.latestRate || 0; }),
                backgroundColor: topics.map(function (t) {
                    return (t.latestRate || 0) > 1000 ? '#ef4444'
                        : ((t.latestRate || 0) > 0 ? '#10b981' : '#e5e7eb');
                }),
                borderRadius: 4
            }]
        },
        options: {
            responsive: true, maintainAspectRatio: false, animation: false, indexAxis: 'y',
            plugins: { legend: { display: false } },
            scales: {
                x: { beginAtZero: true, ticks: { font: { size: 9 } } },
                y: { ticks: { font: { size: 9 } } }
            }
        }
    });
}

/** 生产速率趋势（复用监控页折线图渲染，序列由后端按峰值取 Top 12 且共用统一时间轴） */
async function loadProducerTrendChart() {
    var canvas = document.getElementById('producerRateChart');
    if (!canvas) return;
    try {
        var res = await fetchWithTimeout(API_BASE + '/' + currentCluster
            + '/monitor/timeseries/multi?types=topic_msg_rate&hours=' + producerTimeRangeHours);
        var data = await res.json();
        if (data && data.success && data.data) {
            var axis = (Array.isArray(data.data.times) && data.data.times.length > 0) ? data.data.times : null;
            var datasets = ((data.data.series || {}).topic_msg_rate) || [];
            renderLineChart('producerRateChart', { times: axis, datasets: datasets }, '生产速率趋势', null);
        } else {
            renderLineChart('producerRateChart', { datasets: [] }, '生产速率趋势',
                (data && data.error) ? data.error : '接口返回异常');
        }
    } catch (e) {
        console.warn('加载生产速率趋势失败', e);
        renderLineChart('producerRateChart', { datasets: [] }, '生产速率趋势', e.message);
    }
}

/** 查看某 Topic 的活跃生产者（幂等 / 事务生产者） */
async function viewTopicProducers(topicName) {
    try {
        showLoading();
        var res = await fetchWithTimeout(API_BASE + '/' + currentCluster
            + '/producers/' + encodeURIComponent(topicName));
        var data = await res.json();
        hideLoading();

        if (!data.success) {
            showToast('查询失败: ' + data.error, 'error');
            return;
        }
        var d = data.data || {};
        var producers = d.producers || [];

        var html = '<div class="p-3">';
        html += '<h4 class="mb-2"><i class="bi bi-send-check me-2"></i>' + escapeHtml(topicName) + '</h4>';
        html += '<div class="mb-3 text-muted" style="font-size:12px;">分区数：' + (d.partitionCount || 0) +
            '　活跃生产者：' + producers.length + '</div>';

        if (producers.length > 0) {
            html += '<div class="table-responsive"><table class="table table-sm"><thead><tr>' +
                '<th>分区</th><th>Producer ID</th><th>Epoch</th><th>Last Sequence</th>' +
                '<th>最后写入时间</th><th>Coordinator Epoch</th><th>事务起始位点</th>' +
                '</tr></thead><tbody>';
            var lastPartition = null;
            producers.forEach(function (p) {
                // 一个分区可能有多个活跃生产者，重复分区只显示一次分区号
                var partitionCell = (lastPartition === p.partition)
                    ? '<span class="text-muted" title="同一分区">↑</span>'
                    : '<strong>' + p.partition + '</strong>';
                lastPartition = p.partition;

                var hasTxn = (p.currentTxnStartOffset !== null && p.currentTxnStartOffset !== undefined);
                var hasCoord = (p.coordinatorEpoch !== null && p.coordinatorEpoch !== undefined);

                html += '<tr>' +
                    '<td>' + partitionCell + '</td>' +
                    '<td><code class="small">' + p.producerId + '</code></td>' +
                    '<td>' + p.producerEpoch + '</td>' +
                    '<td>' + (p.lastSequence >= 0 ? p.lastSequence : '-') + '</td>' +
                    '<td><small>' + (p.lastTimestamp > 0
                        ? new Date(p.lastTimestamp).toLocaleString('zh-CN', { hour12: false }) : '-') +
                    '</small></td>' +
                    '<td>' + (hasCoord ? p.coordinatorEpoch : '<span class="text-muted">-</span>') + '</td>' +
                    '<td>' + (hasTxn
                        ? escapeHtml(String(p.currentTxnStartOffset)) +
                          ' <span class="text-danger" style="font-size:11px;">事务进行中</span>'
                        : '<span class="text-muted">-</span>') + '</td>' +
                    '</tr>';
            });
            html += '</tbody></table></div>';
        }
        if (d.message) {
            html += '<div class="alert alert-warning py-2 mb-0" style="font-size:12px;">' +
                '<i class="bi bi-info-circle me-1"></i>' + escapeHtml(d.message) + '</div>';
        }
        html += '</div>';
        showDetailModal('Topic 活跃生产者', html);
    } catch (e) {
        hideLoading();
        showToast('请求失败: ' + e.message, 'error');
    }
}

// ==================== 数据导出 ====================

// 导出消费者组 / Topic 列表（CSV 或 JSON）
function exportData(type, format) {
    if (!currentCluster) { showToast('请先选择集群', 'error'); return; }
    const url = `${API_BASE}/${currentCluster}/export?type=${type}&format=${format}`;
    window.open(url, '_blank');
    showToast('已开始导出 ' + type, 'success');
}

// 导出消息（基于当前选择的 Topic 与最大消息数）
function exportMessages(format) {
    if (!currentCluster) { showToast('请先选择集群', 'error'); return; }
    const topic = document.getElementById('consumeTopic')?.value;
    if (!topic) { showToast('请先在消息浏览页选择 Topic', 'error'); return; }
    const maxMessages = document.getElementById('maxMessages')?.value || 100;
    const url = `${API_BASE}/${currentCluster}/export?type=messages&format=${format}&topic=${encodeURIComponent(topic)}&maxMessages=${maxMessages}`;
    window.open(url, '_blank');
    showToast('已开始导出消息: ' + topic, 'success');
}

// ==================== Kafka Connect 监控 ====================
var connectorsCache = [];
var connectInstancesCache = [];
var currentConnectName = '';

// 拼接 Connect API 地址：/api/kafka/{currentCluster}/connect/{currentConnectName}/...
// 路径含 clusterName 和 connectName，避免不同集群下同名实例冲突
function connectApi(path) {
    return API_BASE + '/' + encodeURIComponent(currentCluster) + '/connect/'
        + encodeURIComponent(currentConnectName) + (path || '');
}

// 加载 Connect 实例列表（下拉选择器）
async function loadConnectInstances() {
    try {
        await ensureClustersLoaded();
        if (!hasEnabledClusters()) {
            showToast('没有可用的集群，请先在集群配置中添加并启用集群', 'error');
            return;
        }

        var res = await fetchWithTimeout(API_BASE + '/' + currentCluster + '/connect-clusters');
        var data = await res.json();
        connectInstancesCache = (data.success && data.data) ? data.data : [];

        var sel = document.getElementById('connectInstanceSelect');
        if (!sel) return;

        // 保留当前选中项
        var prev = currentConnectName;
        sel.innerHTML = '<option value="">-- 请选择 Connect 实例 --</option>';
        connectInstancesCache.forEach(function(inst) {
            var opt = document.createElement('option');
            opt.value = inst.connectName;
            opt.textContent = inst.connectName + ' (' + inst.connectUrl + ')';
            if (!inst.enabled) opt.textContent += ' [已停用]';
            sel.appendChild(opt);
        });

        // 恢复或默认选中第一个
        if (prev && connectInstancesCache.some(function(i) { return i.connectName === prev; })) {
            sel.value = prev;
            currentConnectName = prev;
        } else if (connectInstancesCache.length > 0) {
            currentConnectName = connectInstancesCache[0].connectName;
            sel.value = currentConnectName;
        } else {
            currentConnectName = '';
        }
    } catch (e) {
        console.warn('加载 Connect 实例失败', e);
        showToast('加载 Connect 实例失败: ' + e.message, 'error');
    }
}

// 切换 Connect 实例
function onConnectInstanceChange() {
    var sel = document.getElementById('connectInstanceSelect');
    currentConnectName = sel ? sel.value : '';
    if (currentConnectName) {
        loadConnectors();
    } else {
        renderConnectorsTable([]);
        updateConnectorStats([]);
    }
}

// 加载 Connector 列表
async function loadConnectors() {
    var table = document.getElementById('connectorsTable');
    if (!table) return;

    try {
        await ensureClustersLoaded();
        if (!hasEnabledClusters()) {
            showToast('没有可用的集群，请先在集群配置中添加并启用集群', 'error');
            return;
        }

        // 首次进入先加载实例列表
        if (!currentConnectName) {
            await loadConnectInstances();
        }

        if (!currentConnectName) {
            showToast('请先添加 Connect 实例（点击"管理实例"）', 'error');
            renderConnectorsTable([]);
            updateConnectorStats([]);
            return;
        }

        var res = await fetchWithTimeout(connectApi('/connectors'));
        var data = await res.json();
        if (!data.success) {
            showToast('加载 Connector 失败: ' + (data.error || '未知错误'), 'error');
            renderConnectorsTable([]);
            updateConnectorStats([]);
            return;
        }

        connectorsCache = data.data || [];
        renderConnectorsTable(connectorsCache);
        updateConnectorStats(connectorsCache);

    } catch (e) {
        console.warn('加载 Connector 失败', e);
        showToast('加载 Connector 失败: ' + e.message, 'error');
    }
}

// 更新统计卡片
function updateConnectorStats(connectors) {
    var total = connectors.length;
    var running = 0, failed = 0, paused = 0;
    connectors.forEach(function(c) {
        if (c.state === 'RUNNING') running++;
        else if (c.state === 'FAILED') failed++;
        else if (c.state === 'PAUSED') paused++;
    });
    setStatText('statConnectorTotal', total);
    setStatText('statConnectorRunning', running);
    setStatText('statConnectorFailed', failed);
    setStatText('statConnectorPaused', paused);
}

function setStatText(id, value) {
    var el = document.getElementById(id);
    if (el) el.textContent = value;
}

// 渲染 Connector 表格
function renderConnectorsTable(connectors) {
    var tbody = document.querySelector('#connectorsTable tbody');
    if (!tbody) return;

    if (!connectors || connectors.length === 0) {
        tbody.innerHTML = '<tr><td colspan="6" class="text-center py-5 text-muted"><i class="bi bi-inbox" style="font-size:2rem;opacity:0.4;"></i><p class="mt-2 mb-0">暂无 Connector</p></td></tr>';
        return;
    }

    var html = '';
    connectors.forEach(function(c) {
        var taskCount = c.tasks ? c.tasks.length : 0;
        var stateBadge = connectorStateBadge(c.state);
        html += '<tr>';
        html += '<td><button class="btn-toggle-detail" onclick="toggleConnectorDetail(this, \'' + escapeHtml(c.name) + '\')"><span class="toggle-icon">▶</span></button> <span class="topic-name">' + escapeHtml(c.name) + '</span></td>';
        html += '<td>' + escapeHtml(c.type || '-') + '</td>';
        html += '<td>' + stateBadge + '</td>';
        html += '<td>' + taskCount + '</td>';
        html += '<td><small>' + escapeHtml(c.workerId || '-') + '</small></td>';
        html += '<td class="action-buttons">';
        html += '<button class="btn-warning-action" onclick="openUpdateConfigModal(\'' + escapeHtml(c.name) + '\')" title="修改配置"><i class="bi bi-sliders"></i></button>';
        if (c.state === 'PAUSED') {
            html += '<button class="btn-info-action" onclick="resumeConnector(\'' + escapeHtml(c.name) + '\')" title="恢复"><i class="bi bi-play-fill"></i></button>';
        } else if (c.state === 'RUNNING') {
            html += '<button class="btn-warning-action" onclick="pauseConnector(\'' + escapeHtml(c.name) + '\')" title="暂停"><i class="bi bi-pause-fill"></i></button>';
        }
        html += '<button class="btn-info-action" onclick="restartConnector(\'' + escapeHtml(c.name) + '\')" title="重启"><i class="bi bi-arrow-clockwise"></i></button>';
        html += '<button class="btn-danger-action" onclick="deleteConnector(\'' + escapeHtml(c.name) + '\')" title="删除"><i class="bi bi-trash"></i></button>';
        html += '</td></tr>';
        // 详情行
        html += '<tr class="detail-row" id="connect-detail-' + escapeHtml(c.name).replace(/[^a-zA-Z0-9_-]/g, '_') + '"><td colspan="6" class="detail-cell"><div class="detail-inner" id="connect-detail-content-' + escapeHtml(c.name).replace(/[^a-zA-Z0-9_-]/g, '_') + '"></div></td></tr>';
    });
    tbody.innerHTML = html;
}

// Connector 状态徽章
function connectorStateBadge(state) {
    if (!state) return '<span class="badge badge-secondary">UNKNOWN</span>';
    var cls = 'badge-secondary';
    if (state === 'RUNNING') cls = 'badge-success';
    else if (state === 'FAILED') cls = 'badge-danger';
    else if (state === 'PAUSED') cls = 'badge-warning';
    else if (state === 'UNASSIGNED') cls = 'badge-info';
    return '<span class="badge ' + cls + '">' + escapeHtml(state) + '</span>';
}

// 展开/折叠 Connector 详情（懒加载）
async function toggleConnectorDetail(btn, name) {
    var safeName = name.replace(/[^a-zA-Z0-9_-]/g, '_');
    var detailRow = document.getElementById('connect-detail-' + safeName);
    if (!detailRow) return;

    var isExpanded = detailRow.classList.contains('expanded');
    if (isExpanded) {
        detailRow.classList.remove('expanded');
        btn.classList.remove('expanded');
        return;
    }

    detailRow.classList.add('expanded');
    btn.classList.add('expanded');

    var contentDiv = document.getElementById('connect-detail-content-' + safeName);
    if (!contentDiv) return;

    // 懒加载详情
    try {
        var res = await fetchWithTimeout(connectApi('/connectors/' + encodeURIComponent(name)));
        var data = await res.json();
        if (data.success) {
            contentDiv.innerHTML = renderConnectorDetail(data.data);
        } else {
            contentDiv.innerHTML = '<div class="text-center py-3 text-danger">获取详情失败: ' + escapeHtml(data.error || '未知错误') + '</div>';
        }
    } catch (e) {
        contentDiv.innerHTML = '<div class="text-center py-3 text-danger">请求失败: ' + escapeHtml(e.message) + '</div>';
    }
}

// 渲染 Connector 详情内容
function renderConnectorDetail(connector) {
    var html = '<div class="detail-meta">';
    html += '<div class="detail-meta-item"><div class="meta-label">状态</div><div class="meta-value">' + connectorStateBadge(connector.state) + '</div></div>';
    html += '<div class="detail-meta-item"><div class="meta-label">类型</div><div class="meta-value">' + escapeHtml(connector.type || '-') + '</div></div>';
    html += '<div class="detail-meta-item"><div class="meta-label">Worker</div><div class="meta-value"><small>' + escapeHtml(connector.workerId || '-') + '</small></div></div>';
    html += '</div>';

    // Tasks 列表
    html += '<h6 class="fw-bold mb-2"><i class="bi bi-list-task me-1"></i>Tasks</h6>';
    if (connector.tasks && connector.tasks.length > 0) {
        html += '<table class="table table-sm"><thead><tr><th>Task ID</th><th>状态</th><th>Worker</th><th>操作</th></tr></thead><tbody>';
        connector.tasks.forEach(function(t) {
            html += '<tr><td>' + t.id + '</td><td>' + connectorStateBadge(t.state) + '</td><td><small>' + escapeHtml(t.workerId || '-') + '</small></td>';
            html += '<td><button class="btn-info-action" onclick="restartConnectorTask(\'' + escapeHtml(connector.name) + '\', ' + t.id + ')"><i class="bi bi-arrow-clockwise me-1"></i>重启 Task</button></td></tr>';
            if (t.trace) {
                html += '<tr><td colspan="4"><div class="alert alert-danger py-2 px-3 mb-0" style="font-size:12px;max-height:120px;overflow:auto;white-space:pre-wrap;">' + escapeHtml(t.trace) + '</div></td></tr>';
            }
        });
        html += '</tbody></table>';
    } else {
        html += '<p class="text-muted small">无 Task 信息</p>';
    }

    // Config 配置
    html += '<h6 class="fw-bold mb-2 mt-3"><i class="bi bi-gear me-1"></i>配置</h6>';
    if (connector.config && Object.keys(connector.config).length > 0) {
        html += '<table class="table table-sm"><thead><tr><th>配置项</th><th>值</th></tr></thead><tbody>';
        Object.keys(connector.config).forEach(function(key) {
            html += '<tr><td><code>' + escapeHtml(key) + '</code></td><td><small>' + escapeHtml(connector.config[key] || '-') + '</small></td></tr>';
        });
        html += '</tbody></table>';
    } else {
        html += '<p class="text-muted small">无配置信息</p>';
    }

    return html;
}

// 打开新建 Connector 模态框
function openCreateConnectorModal() {
    document.getElementById('connectorName').value = '';
    document.getElementById('connectorClass').value = '';
    document.getElementById('connectorTasksMax').value = '1';
    document.getElementById('connectorConfigJson').value = '';
    var modal = new bootstrap.Modal(document.getElementById('createConnectorModal'));
    modal.show();
}

// 创建 Connector
async function createConnector() {
    var name = document.getElementById('connectorName').value.trim();
    var jsonStr = document.getElementById('connectorConfigJson').value.trim();

    if (!name) { showToast('请输入 Connector 名称', 'error'); return; }
    if (!jsonStr) { showToast('请输入配置 JSON', 'error'); return; }

    var config;
    try {
        config = JSON.parse(jsonStr);
    } catch (e) {
        showToast('配置 JSON 格式错误: ' + e.message, 'error');
        return;
    }

    // 确保 name 字段与输入框一致
    config.name = name;

    try {
        var res = await fetchWithTimeout(connectApi('/connectors'), {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(config)
        });
        var data = await res.json();
        if (data.success) {
            showToast('Connector 创建成功', 'success');
            var modal = bootstrap.Modal.getInstance(document.getElementById('createConnectorModal'));
            if (modal) modal.hide();
            loadConnectors();
        } else {
            showToast('创建失败: ' + (data.error || '未知错误'), 'error');
        }
    } catch (e) {
        showToast('创建失败: ' + e.message, 'error');
    }
}

// 暂停 Connector
async function pauseConnector(name) {
    if (!confirm('确定暂停 Connector "' + name + '" 吗？')) return;
    try {
        var res = await fetchWithTimeout(connectApi('/connectors/' + encodeURIComponent(name) + '/pause'), { method: 'PUT' });
        var data = await res.json();
        if (data.success) { showToast('已暂停', 'success'); loadConnectors(); }
        else showToast('暂停失败: ' + (data.error || ''), 'error');
    } catch (e) { showToast('暂停失败: ' + e.message, 'error'); }
}

// 恢复 Connector
async function resumeConnector(name) {
    try {
        var res = await fetchWithTimeout(connectApi('/connectors/' + encodeURIComponent(name) + '/resume'), { method: 'PUT' });
        var data = await res.json();
        if (data.success) { showToast('已恢复', 'success'); loadConnectors(); }
        else showToast('恢复失败: ' + (data.error || ''), 'error');
    } catch (e) { showToast('恢复失败: ' + e.message, 'error'); }
}

// 重启 Connector
async function restartConnector(name) {
    if (!confirm('确定重启 Connector "' + name + '" 吗？')) return;
    try {
        var res = await fetchWithTimeout(connectApi('/connectors/' + encodeURIComponent(name) + '/restart'), { method: 'POST' });
        var data = await res.json();
        if (data.success) { showToast('已重启', 'success'); loadConnectors(); }
        else showToast('重启失败: ' + (data.error || ''), 'error');
    } catch (e) { showToast('重启失败: ' + e.message, 'error'); }
}

// 重启 Connector Task
async function restartConnectorTask(name, taskId) {
    try {
        var res = await fetchWithTimeout(connectApi('/connectors/' + encodeURIComponent(name) + '/tasks/' + taskId + '/restart'), { method: 'POST' });
        var data = await res.json();
        if (data.success) { showToast('Task ' + taskId + ' 已重启', 'success'); loadConnectors(); }
        else showToast('重启失败: ' + (data.error || ''), 'error');
    } catch (e) { showToast('重启失败: ' + e.message, 'error'); }
}

// 删除 Connector
async function deleteConnector(name) {
    if (!confirm('确定删除 Connector "' + name + '" 吗？此操作不可恢复。')) return;
    try {
        var res = await fetchWithTimeout(connectApi('/connectors/' + encodeURIComponent(name)), { method: 'DELETE' });
        var data = await res.json();
        if (data.success) { showToast('已删除', 'success'); loadConnectors(); }
        else showToast('删除失败: ' + (data.error || ''), 'error');
    } catch (e) { showToast('删除失败: ' + e.message, 'error'); }
}

// 打开修改 Connector 配置模态框（懒加载现有配置）
async function openUpdateConfigModal(name) {
    document.getElementById('updateConfigConnectorName').value = name;
    document.getElementById('updateConfigJson').value = '// 正在加载现有配置 ...';
    var modal = new bootstrap.Modal(document.getElementById('updateConfigModal'));
    modal.show();
    try {
        var res = await fetchWithTimeout(connectApi('/connectors/' + encodeURIComponent(name)));
        var data = await res.json();
        if (data.success && data.data && data.data.config) {
            document.getElementById('updateConfigJson').value = JSON.stringify(data.data.config, null, 2);
        } else {
            document.getElementById('updateConfigJson').value = '// 无法加载现有配置: ' + (data.error || '无 config 数据');
        }
    } catch (e) {
        document.getElementById('updateConfigJson').value = '// 加载失败: ' + e.message;
    }
}

// 提交修改 Connector 配置
async function submitUpdateConfig() {
    var name = document.getElementById('updateConfigConnectorName').value;
    var jsonStr = document.getElementById('updateConfigJson').value.trim();
    if (!jsonStr) { showToast('配置 JSON 不能为空', 'error'); return; }
    if (jsonStr.indexOf('// ') === 0) { showToast('请先等待配置加载完成或填入有效 JSON', 'error'); return; }

    var config;
    try {
        config = JSON.parse(jsonStr);
    } catch (e) {
        showToast('配置 JSON 格式错误: ' + e.message, 'error');
        return;
    }

    if (!confirm('确定使用上述配置完全覆盖 Connector "' + name + '" 吗？\n\n该操作不可恢复，建议先备份当前配置。')) return;

    try {
        var res = await fetchWithTimeout(connectApi('/connectors/' + encodeURIComponent(name) + '/config'), {
            method: 'PUT',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(config)
        });
        var data = await res.json();
        if (data.success) {
            showToast('配置已更新，Connector 将自动重启应用新配置', 'success');
            var modal = bootstrap.Modal.getInstance(document.getElementById('updateConfigModal'));
            if (modal) modal.hide();
            loadConnectors();
        } else {
            showToast('更新失败: ' + (data.error || ''), 'error');
        }
    } catch (e) {
        showToast('更新失败: ' + e.message, 'error');
    }
}

// ==================== Connect 实例管理 ====================

// 打开管理实例模态框
async function openManageConnectModal() {
    var modal = new bootstrap.Modal(document.getElementById('manageConnectModal'));
    modal.show();
    await renderConnectInstancesTable();
}

// 渲染实例管理表格
async function renderConnectInstancesTable() {
    var tbody = document.querySelector('#connectInstancesTable tbody');
    if (!tbody) return;

    try {
        await ensureClustersLoaded();
        var res = await fetchWithTimeout(API_BASE + '/' + currentCluster + '/connect-clusters');
        var data = await res.json();
        connectInstancesCache = (data.success && data.data) ? data.data : [];

        if (connectInstancesCache.length === 0) {
            tbody.innerHTML = '<tr><td colspan="5" class="text-center text-muted py-3">暂无 Connect 实例，请在下方添加</td></tr>';
            return;
        }

        var html = '';
        connectInstancesCache.forEach(function(inst) {
            html += '<tr>';
            html += '<td><strong>' + escapeHtml(inst.connectName) + '</strong></td>';
            html += '<td><code>' + escapeHtml(inst.connectUrl) + '</code></td>';
            html += '<td><span class="badge badge-' + (inst.enabled ? 'success' : 'secondary') + '">' + (inst.enabled ? '启用' : '停用') + '</span></td>';
            html += '<td>' + (escapeHtml(inst.remark) || '-') + '</td>';
            html += '<td><div class="action-buttons">' +
                '<button class="btn-success-action" onclick="testConnectInstance(\'' + escapeHtml(inst.connectName) + '\')" title="测试连接"><i class="bi bi-plug"></i></button>' +
                '<button class="btn-info-action" onclick="editConnectInstance(' + inst.id + ')" title="编辑"><i class="bi bi-pencil"></i></button>' +
                '<button class="btn-danger-action" onclick="deleteConnectInstance(' + inst.id + ')" title="删除"><i class="bi bi-trash"></i></button>' +
                '</div></td></tr>';
        });
        tbody.innerHTML = html;
    } catch (e) {
        console.warn('加载实例列表失败', e);
        showToast('加载实例列表失败: ' + e.message, 'error');
    }
}

// 添加 Connect 实例
async function addConnectInstance() {
    var name = document.getElementById('newConnectName').value.trim();
    var url = document.getElementById('newConnectUrl').value.trim();
    var remark = document.getElementById('newConnectRemark').value.trim();

    if (!name) { showToast('请输入实例名称', 'error'); return; }
    if (!url) { showToast('请输入 Connect 地址', 'error'); return; }

    try {
        var res = await fetchWithTimeout(API_BASE + '/' + currentCluster + '/connect-clusters', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ connectName: name, connectUrl: url, remark: remark || null, enabled: true })
        });
        var data = await res.json();
        if (data.success) {
            showToast('实例添加成功', 'success');
            document.getElementById('newConnectName').value = '';
            document.getElementById('newConnectUrl').value = '';
            document.getElementById('newConnectRemark').value = '';
            await renderConnectInstancesTable();
            await loadConnectInstances();
        } else {
            showToast('添加失败: ' + (data.error || ''), 'error');
        }
    } catch (e) {
        showToast('添加失败: ' + e.message, 'error');
    }
}

// 打开编辑实例模态框
function editConnectInstance(id) {
    var inst = connectInstancesCache.find(function(i) { return i.id === id; });
    if (!inst) return;
    document.getElementById('editConnectId').value = inst.id;
    document.getElementById('editConnectName').value = inst.connectName || '';
    document.getElementById('editConnectUrl').value = inst.connectUrl || '';
    document.getElementById('editConnectRemark').value = inst.remark || '';
    document.getElementById('editConnectEnabled').checked = inst.enabled !== undefined ? inst.enabled : true;
    var modal = new bootstrap.Modal(document.getElementById('editConnectModal'));
    modal.show();
}

// 更新 Connect 实例
async function updateConnectInstance() {
    var id = document.getElementById('editConnectId').value;
    var name = document.getElementById('editConnectName').value.trim();
    var url = document.getElementById('editConnectUrl').value.trim();
    var remark = document.getElementById('editConnectRemark').value.trim();
    var enabled = document.getElementById('editConnectEnabled').checked;

    if (!name) { showToast('请输入实例名称', 'error'); return; }
    if (!url) { showToast('请输入 Connect 地址', 'error'); return; }

    try {
        var res = await fetchWithTimeout('/api/connect-clusters/' + id, {
            method: 'PUT',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ connectName: name, connectUrl: url, remark: remark || null, enabled: enabled })
        });
        var data = await res.json();
        if (data.success) {
            showToast('实例更新成功', 'success');
            var modal = bootstrap.Modal.getInstance(document.getElementById('editConnectModal'));
            if (modal) modal.hide();
            await renderConnectInstancesTable();
            await loadConnectInstances();
        } else {
            showToast('更新失败: ' + (data.error || ''), 'error');
        }
    } catch (e) {
        showToast('更新失败: ' + e.message, 'error');
    }
}

// 删除 Connect 实例
async function deleteConnectInstance(id) {
    var inst = connectInstancesCache.find(function(i) { return i.id === id; });
    var name = inst ? inst.connectName : id;
    if (!await confirmAction('确定删除 Connect 实例 "' + name + '" 吗？此操作仅删除本系统内的配置，不会删除远端 Connector。', {
        title: '删除确认', confirmText: '确认删除', level: 'danger'
    })) return;
    try {
        var res = await fetchWithTimeout('/api/connect-clusters/' + id, { method: 'DELETE' });
        var data = await res.json();
        if (data.success) {
            showToast('实例已删除', 'success');
            await renderConnectInstancesTable();
            await loadConnectInstances();
        } else {
            showToast('删除失败: ' + (data.error || ''), 'error');
        }
    } catch (e) {
        showToast('删除失败: ' + e.message, 'error');
    }
}

// 测试 Connect 连接
async function testConnectInstance(connectName) {
    showToast('正在测试连接 ' + connectName + ' ...', 'info');
    try {
        var res = await fetchWithTimeout(API_BASE + '/' + encodeURIComponent(currentCluster) + '/connect/' + encodeURIComponent(connectName) + '/test');
        var data = await res.json();
        if (data.success) {
            showToast('连接成功: ' + connectName + ' (版本 ' + (data.version || '未知') + ')', 'success');
        } else {
            showToast('连接失败: ' + (data.error || '无法访问 ' + data.url), 'error');
        }
    } catch (e) {
        showToast('测试失败: ' + e.message, 'error');
    }
}
