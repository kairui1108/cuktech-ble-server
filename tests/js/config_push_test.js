#!/usr/bin/env node
/**
 * config.html Webhook / WebSocket 配置区契约测试。
 * 锁住：GET /api/config 回填 → 编辑 → POST payload 往返、设备过滤归一化、
 * 请求头行解析、以及提交前的本地校验（错误配置不落盘触发重启）。
 *
 * Usage: node tests/js/config_push_test.js
 */
'use strict';

const fs = require('fs');
const path = require('path');
const vm = require('vm');

const WEB = path.resolve(__dirname, '../../web');

let failed = 0;
let passed = 0;
function ok(cond, label, detail) {
    if (cond) { passed++; console.log(`  ok   ${label}`); }
    else { failed++; console.log(`  FAIL ${label}${detail ? ' — ' + detail : ''}`); }
}
function eq(actual, expected, label) {
    ok(JSON.stringify(actual) === JSON.stringify(expected), label,
       `got ${JSON.stringify(actual)} want ${JSON.stringify(expected)}`);
}

function extractInlineScripts(htmlPath) {
    const html = fs.readFileSync(htmlPath, 'utf8');
    const scripts = [];
    const re = /<script(?![^>]*src=)[^>]*>([\s\S]*?)<\/script>/g;
    let m;
    while ((m = re.exec(html))) scripts.push(m[1]);
    return scripts.join('\n');
}

const CONFIG_PAYLOAD = {
    ok: true,
    config: {
        ble: { mac: 'AA:BB:CC:DD:EE:01', token: '****1234', ble_key: '****abcd', scan_timeout: 10 },
        mqtt: { enabled: false, host: '', port: 1883, username: '', password: '', topic_prefix: 'cuktech/charger' },
        bemfa: { enabled: false, uid: '', name_c1: '', name_c2: '', name_c3: '', name_a: '', name_ble: '' },
        server: { port: 8199, log_level: 'info', history_retention_days: 2, session_retention_days: 30 },
        webhook: {
            enabled: true,
            interval: 5,
            timeout: 2,
            targets: [
                { url: 'http://127.0.0.1:18780/charger', headers: { Authorization: 'Bear****cret' }, devices: [] },
            ],
        },
        websocket: {
            enabled: true,
            interval: 1,
            servers: [
                { host: '0.0.0.0', port: 8765, path: '/ws', devices: ['desk'] },
            ],
        },
    },
};
const DEVICES_PAYLOAD = {
    ok: true,
    devices: [
        { id: 'default', name: '书房充电器', mac: 'AA:BB:CC:DD:EE:01', connected: true, topic_prefix: 'cuktech/charger', is_primary: true },
        { id: 'desk', name: '书桌充电器', mac: 'AA:BB:CC:DD:EE:02', connected: false, topic_prefix: 'cuktech/charger/desk', is_primary: false },
    ],
};

function buildSandbox() {
    const els = new Map();
    const posts = [];
    function makeEl(id) {
        return {
            id: id || '', value: '', checked: false, textContent: '', innerHTML: '', hidden: false,
            style: { setProperty() {}, getPropertyValue() { return ''; }, removeProperty() {}, cssText: '' },
            dataset: {}, className: '', children: [], options: [], attrs: {},
            classList: { add() {}, remove() {}, toggle() {}, contains() { return false; } },
            setAttribute(k, v) { this.attrs[k] = String(v); },
            getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; },
            appendChild() {}, remove() {},
            addEventListener() {}, querySelector() { return null; }, querySelectorAll() { return []; },
            closest() { return null; }, focus() {}, blur() {},
        };
    }
    function getEl(id) {
        if (!els.has(id)) els.set(id, makeEl(id));
        return els.get(id);
    }
    const sandbox = {
        console: { log() {}, warn() {}, error() {} },
        Intl, URL,
        setTimeout: (fn) => { if (typeof fn === 'function') fn(); return 0; },
        clearTimeout() {}, setInterval: () => 0, clearInterval() {},
        Promise, JSON, Math, Date, RegExp, String, Number, Boolean, Object, Array,
        isNaN, parseFloat, parseInt, Error, Map, Set,
        fetch: (url, init) => {
            const u = String(url);
            if (init && init.method === 'POST') {
                posts.push({ url: u, body: JSON.parse(init.body || '{}') });
                return Promise.resolve({ ok: true, status: 200, json: () => Promise.resolve({ ok: true }) });
            }
            if (u.indexOf('/api/devices') >= 0) return Promise.resolve({ ok: true, status: 200, json: () => Promise.resolve(DEVICES_PAYLOAD) });
            if (u.indexOf('/api/config') >= 0) return Promise.resolve({ ok: true, status: 200, json: () => Promise.resolve(CONFIG_PAYLOAD) });
            return Promise.resolve({ ok: true, status: 200, json: () => Promise.resolve({ ok: true }) });
        },
        confirm: () => true,
        localStorage: { getItem: () => null, setItem() {}, removeItem() {} },
        navigator: { language: 'zh-CN' },
        location: { origin: 'http://charger.local', href: 'http://charger.local/config.html', reload() {} },
        getComputedStyle: () => ({ getPropertyValue: () => '' }),
        addEventListener() {}, removeEventListener() {}, dispatchEvent() { return true; },
        CustomEvent: function (type, init) { this.type = type; this.detail = init && init.detail; },
    };
    sandbox.window = sandbox;
    sandbox.document = {
        documentElement: makeEl('html'), body: makeEl('body'), head: makeEl('head'),
        title: '', readyState: 'complete',
        getElementById: getEl, querySelector: () => null, querySelectorAll: () => [],
        createElement: () => makeEl('new'), addEventListener() {},
    };
    vm.createContext(sandbox);
    for (const f of ['static/locales/zh-CN.js', 'static/locales/en.js', 'static/i18n.js']) {
        vm.runInContext(fs.readFileSync(path.join(WEB, f), 'utf8'), sandbox, { filename: f });
    }
    vm.runInContext(extractInlineScripts(path.join(WEB, 'config.html')), sandbox, { filename: 'config.html' });
    sandbox.__posts = posts;
    return sandbox;
}

function peek(ctx, expr) { return vm.runInContext(expr, ctx); }
function lastPostConfig(ctx) {
    const post = ctx.__posts.filter((p) => p.url.indexOf('/api/config') >= 0).pop();
    return post && post.body.config;
}
function save(ctx) { return peek(ctx, 'saveConfig()'); }

const ctx = buildSandbox();

setTimeout(async () => {
    console.log('\n-- 加载：GET /api/config 回填 webhook / websocket --');
    {
        eq(peek(ctx, 'JSON.stringify(_webhookTargets)'), JSON.stringify([{
            url: 'http://127.0.0.1:18780/charger',
            headersText: 'Authorization: Bear****cret',
            devices: ['*'],
        }]), 'webhook 目标回填（devices 空 → 全部设备）');
        eq(peek(ctx, 'JSON.stringify(_websocketServers)'), JSON.stringify([{
            host: '0.0.0.0', port: 8765, path: '/ws', devices: ['desk'],
        }]), 'websocket 服务端回填（保留设备过滤）');
        eq(peek(ctx, 'document.getElementById("webhook_enabled").checked'), true,
           'webhook 启用开关回填');
        eq(peek(ctx, 'document.getElementById("websocket_interval").value'), 1,
           'websocket 周期回填');
        ok(peek(ctx, 'document.getElementById("webhookTargetList").innerHTML').indexOf('18780') >= 0,
           '目标渲染进列表');
        ok(peek(ctx, 'document.getElementById("websocketServerList").innerHTML').indexOf('8765') >= 0,
           '服务端渲染进列表');
    }

    console.log('\n-- 保存 payload 往返 --');
    {
        const idx = ctx.__posts.length;
        await save(ctx);
        ok(ctx.__posts.length > idx, '正常配置可以提交');
        const cfg = ctx.__posts[ctx.__posts.length - 1].body.config;
        eq(cfg.webhook.enabled, true, 'webhook.enabled');
        eq(cfg.webhook.interval, 5, 'webhook.interval 是数字');
        eq(cfg.webhook.timeout, 2, 'webhook.timeout 是数字');
        eq(cfg.webhook.targets, [{
            url: 'http://127.0.0.1:18780/charger',
            headers: { Authorization: 'Bear****cret' },
            devices: ['*'],
        }], 'webhook 目标原样回传（打码 header 由服务端换回明文）');
        eq(cfg.websocket.servers, [{
            host: '0.0.0.0', port: 8765, path: '/ws', devices: ['desk'],
        }], 'websocket 服务端原样回传');
    }

    console.log('\n-- 新增 / 修改目标与服务端 --');
    {
        peek(ctx, 'addWebhookTarget()');
        peek(ctx, `updateWebhookTarget(1, 'url', 'https://example.com/hook')`);
        peek(ctx, `updateWebhookTarget(1, 'headersText', 'X-Token: abc\\nX-Mode: test')`);
        peek(ctx, `toggleWebhookDevice(1, 'desk', true)`);
        eq(peek(ctx, 'JSON.stringify(_webhookTargets[1].devices)'), JSON.stringify(['desk']),
           '取消"全部"后勾选具体设备');

        peek(ctx, 'addWebsocketServer()');
        eq(peek(ctx, 'Number(_websocketServers[1].port)'), 8766,
           '新增服务端自动避开已用端口');
        peek(ctx, `updateWebsocketServer(1, 'path', '/data')`);
        peek(ctx, `toggleWebsocketDevice(0, 'desk', false)`);
        eq(peek(ctx, 'JSON.stringify(_websocketServers[0].devices)'), JSON.stringify([]),
           '取消唯一具体设备后变为未选择（保存会被校验拦下）');
        peek(ctx, `toggleWebsocketDevice(0, 'default', true)`);

        const idx = ctx.__posts.length;
        await save(ctx);
        ok(ctx.__posts.length > idx, '修改后保存提交');
        const cfg = ctx.__posts[ctx.__posts.length - 1].body.config;
        eq(cfg.webhook.targets.length, 2, '两个 webhook 目标');
        eq(cfg.webhook.targets[1], {
            url: 'https://example.com/hook',
            headers: { 'X-Token': 'abc', 'X-Mode': 'test' },
            devices: ['desk'],
        }, '新增目标 URL/headers/devices 落进 payload');
        eq(cfg.websocket.servers.length, 2, '两个 WebSocket 服务端');
        eq(cfg.websocket.servers[1].path, '/data', '新增服务端路径保存');
        eq(cfg.websocket.servers[0].devices, ['default'], '服务端设备过滤保存');
    }

    console.log('\n-- 本地校验：明显无效的配置不提交 --');
    {
        const before = ctx.__posts.length;

        peek(ctx, `document.getElementById('webhook_enabled').checked = true`);
        peek(ctx, `_webhookTargets = []`);
        await save(ctx);
        eq(ctx.__posts.length, before, '启用 Webhook 但没有目标 → 不提交');
        peek(ctx, `addWebhookTarget(); updateWebhookTarget(0, 'url', 'https://example.com/ok')`);

        peek(ctx, `updateWebhookTarget(0, 'url', 'ftp://example.com/bad')`);
        await save(ctx);
        eq(ctx.__posts.length, before, '非法 URL → 不提交');
        peek(ctx, `updateWebhookTarget(0, 'url', 'https://example.com/ok')`);

        peek(ctx, `updateWebhookTarget(0, 'headersText', 'no-colon-line')`);
        await save(ctx);
        eq(ctx.__posts.length, before, '请求头缺冒号 → 不提交');
        peek(ctx, `updateWebhookTarget(0, 'headersText', 'X-Ok: yes')`);

        peek(ctx, `toggleWebhookDevice(0, 'default', true)`);
        peek(ctx, `toggleWebhookDevice(0, 'default', false)`);
        await save(ctx);
        eq(ctx.__posts.length, before, '没有任何设备被选 → 不提交');
        peek(ctx, `toggleWebhookAllDevices(0, true)`);

        peek(ctx, `document.getElementById('websocket_enabled').checked = true`);
        peek(ctx, `_websocketServers = []`);
        await save(ctx);
        eq(ctx.__posts.length, before, '启用 WebSocket 但没有服务端 → 不提交');
        peek(ctx, `addWebsocketServer()`);

        peek(ctx, `updateWebsocketServer(0, 'port', 8199)`);
        await save(ctx);
        eq(ctx.__posts.length, before, '端口与主 Web 端口冲突 → 不提交');
        peek(ctx, `updateWebsocketServer(0, 'port', 8765)`);
        peek(ctx, `addWebsocketServer(); updateWebsocketServer(1, 'port', 8765)`);
        await save(ctx);
        eq(ctx.__posts.length, before, '端口重复 → 不提交');
        peek(ctx, `updateWebsocketServer(1, 'port', 8766)`);

        peek(ctx, `document.getElementById('webhook_interval').value = 0`);
        await save(ctx);
        eq(ctx.__posts.length, before, '周期为 0 → 不提交');
        peek(ctx, `document.getElementById('webhook_interval').value = 5`);

        await save(ctx);
        ok(ctx.__posts.length > before, '修正后可以提交');
    }

    // 关掉 enabled 后空 targets/servers 是合法的（允许先停用再清空）
    {
        peek(ctx, `document.getElementById('webhook_enabled').checked = false`);
        peek(ctx, `document.getElementById('websocket_enabled').checked = false`);
        peek(ctx, `_webhookTargets = []; _websocketServers = []`);
        const before = ctx.__posts.length;
        await save(ctx);
        ok(ctx.__posts.length > before, '停用后空列表仍可保存');
        const cfg = ctx.__posts[ctx.__posts.length - 1].body.config;
        eq(cfg.webhook.targets, [], '空 webhook targets 写入');
        eq(cfg.websocket.servers, [], '空 websocket servers 写入');
    }

    console.log(`\nAll ${passed} webhook/websocket config checks passed.`);
    process.exit(failed ? 1 : 0);
}, 0);
