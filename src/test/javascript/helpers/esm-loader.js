// 测试基建：data: URL 加载 ESM 的契约 seam（CommonJS，无 npm 依赖）
// 项目无 package.json，浏览器 shared/*.js 也无法被 Node 直接解析相对 import；
// 统一在此生成 data: URL、注入 nonce 并构建共享模块的 URL 映射。
const fs = require('node:fs');
const path = require('node:path');

const SHARED_DIR = path.join(__dirname, '../../../main/resources/static/js/shared');

let nonce = 0;

function toDataUrl(src) {
    return 'data:text/javascript;base64,' + Buffer.from(src).toString('base64');
}

function appendNonce(src) {
    return src + '\n// nonce=' + (++nonce);
}

// 加载源码字符串；注入唯一 nonce 以拿到全新的模块实例（如独立的注册 Map）。
function loadWithNonce(src) {
    return import(toDataUrl(appendNonce(src)));
}

// 从文件读取并加载 ESM；transform 用于重写相对 import，nonce 用于隔离模块实例。
function loadSharedModule(filePath, { nonce: fresh = false, transform = null } = {}) {
    let src = fs.readFileSync(filePath, 'utf8');
    if (transform) src = transform(src);
    return import(toDataUrl(fresh ? appendNonce(src) : src));
}

// 构建 shared/ 下模块名 -> data: URL 的映射；与页面内联 module 的
// /js/shared/<name> import 一一对应。feedback.js 的相对引用同步重写。
// nonce=true 时 page-registry.js 条目带唯一 nonce，确保测试拿到独立注册 Map。
function buildSharedUrls(sharedDir = SHARED_DIR, { nonce: fresh = false } = {}) {
    const feedbackUrl = toDataUrl(fs.readFileSync(path.join(sharedDir, 'feedback.js'), 'utf8'));
    const rewriteFeedback = src => src.replace(
        "'./feedback.js'", JSON.stringify(feedbackUrl));
    return {
        'cluster-context.js': toDataUrl(fs.readFileSync(path.join(sharedDir, 'cluster-context.js'), 'utf8')),
        'http-request.js': toDataUrl(rewriteFeedback(fs.readFileSync(path.join(sharedDir, 'http-request.js'), 'utf8'))),
        'dom-utils.js': toDataUrl(rewriteFeedback(fs.readFileSync(path.join(sharedDir, 'dom-utils.js'), 'utf8'))),
        'feedback.js': feedbackUrl,
        'table-utils.js': toDataUrl(fs.readFileSync(path.join(sharedDir, 'table-utils.js'), 'utf8')),
        'chart-utils.js': toDataUrl(fs.readFileSync(path.join(sharedDir, 'chart-utils.js'), 'utf8')),
        'page-registry.js': toDataUrl(fresh
            ? appendNonce(fs.readFileSync(path.join(sharedDir, 'page-registry.js'), 'utf8'))
            : fs.readFileSync(path.join(sharedDir, 'page-registry.js'), 'utf8'))
    };
}

// 把页面内联 module 中的 /js/shared/<name> 重写为 buildSharedUrls 映射的 data: URL。
function rewriteSharedImports(src, sharedUrls) {
    return src.replace(/from '\/js\/shared\/([^']+)'/g, (_, name) => `from '${sharedUrls[name]}'`);
}

module.exports = {
    toDataUrl,
    loadWithNonce,
    loadSharedModule,
    buildSharedUrls,
    rewriteSharedImports
};
