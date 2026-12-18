"""push_service：webhook 定时推送与多 WebSocket 服务端行为测试。"""
import asyncio
import json
import socket
import sys
from pathlib import Path
from types import SimpleNamespace

import aiohttp
from aiohttp import web
import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from config import (  # noqa: E402
    WebhookConfig, WebhookTargetConfig,
    WebSocketConfig, WebSocketServerConfig,
)
from push_service import (  # noqa: E402
    WebhookDispatcher, WebSocketServerManager, build_snapshot,
    normalize_device_filter,
)


class FakeTopics:
    def __init__(self, prefix):
        self.prefix = prefix


class FakeState:
    def __init__(self, power):
        self.power = power

    async def to_dict(self):
        return {
            "connected": True,
            "authenticated": True,
            "ports": {"1": {"voltage": 20.0, "current": 1.0,
                            "power": self.power, "active": True,
                            "protocol": "PD", "enabled": True}},
            "settings": {"21": 0},
            "protocol_extend": 0,
            "protocol_switches": {},
            "device_model": "test",
            "firmware_version": "1.0",
        }


def make_registry():
    default_rt = SimpleNamespace(
        device_id="default", name="主充电器", mac="AA:BB:CC:DD:EE:01",
        topics=FakeTopics("cuktech/charger"), state=FakeState(50.0))
    desk_rt = SimpleNamespace(
        device_id="desk", name="书桌", mac="AA:BB:CC:DD:EE:02",
        topics=FakeTopics("cuktech/charger/desk"), state=FakeState(30.0))
    return [default_rt, desk_rt]


class FakeRegistry:
    def __init__(self):
        self.items = make_registry()

    def __iter__(self):
        return iter(self.items)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def start_http(handler_factory):
    app = web.Application()
    factory = handler_factory()
    app.router.add_post("/hook", factory)
    app.router.add_post("/hook2", factory)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    return runner, f"http://127.0.0.1:{port}"


class TestSnapshot:
    async def test_all_devices_snapshot_shape(self):
        snap = await build_snapshot(FakeRegistry())
        assert snap["type"] == "charger_state"
        assert snap["schema"] == 1
        assert isinstance(snap["timestamp"], int)
        assert [d["device_id"] for d in snap["devices"]] == ["default", "desk"]
        default = snap["devices"][0]
        assert default["name"] == "主充电器"
        assert default["topic_prefix"] == "cuktech/charger"
        assert default["ports"]["1"]["power"] == 50.0
        assert "authenticated" in default

    async def test_device_filter_and_normalization(self):
        reg = FakeRegistry()
        only_desk = await build_snapshot(reg, ["desk"])
        assert [d["device_id"] for d in only_desk["devices"]] == ["desk"]
        all_devices = await build_snapshot(reg, ["*"])
        assert len(all_devices["devices"]) == 2
        assert normalize_device_filter([]) is None
        assert normalize_device_filter(["*"]) is None
        assert normalize_device_filter(["default", "desk"]) == frozenset(
            {"default", "desk"})


class TestWebhookDispatcher:
    async def test_push_once_posts_json_headers_and_isolates_failures(self):
        received = []
        lock = asyncio.Lock()

        def factory():
            async def handler(request):
                async with lock:
                    received.append({
                        "headers": dict(request.headers),
                        "body": await request.json(),
                        "path": request.path,
                    })
                return web.json_response({"ok": True})
            return handler

        runner, base = await start_http(factory)
        dead_port = free_port()
        provider_calls = []

        async def provider(devices):
            provider_calls.append(devices)
            return await build_snapshot(FakeRegistry(), devices)

        cfg = WebhookConfig(
            enabled=True, interval=10.0, timeout=0.5,
            targets=[
                WebhookTargetConfig(
                    url=f"{base}/hook",
                    headers={"X-Custom": "yes"},
                    devices=["default"]),
                WebhookTargetConfig(url=f"{base}/hook2"),
                WebhookTargetConfig(url=f"http://127.0.0.1:{dead_port}/hook"),
            ])
        dispatcher = WebhookDispatcher(cfg, provider)
        try:
            results = await dispatcher.push_once()
            assert len(results) == 3
            assert [r["ok"] for r in results] == [True, True, False]
            assert dispatcher.stats["push_count"] == 3
            assert dispatcher.stats["success_count"] == 2
            assert dispatcher.stats["failure_count"] == 1
            assert dispatcher.stats["last_error"]["url"].endswith("/hook")
            assert dispatcher.stats["last_push_at"] is not None
            assert len(received) == 2
            by_path = {item["path"]: item for item in received}
            assert by_path["/hook"]["headers"]["X-Custom"] == "yes"
            assert by_path["/hook"]["body"]["devices"][0]["device_id"] == "default"
            assert len(by_path["/hook"]["body"]["devices"]) == 1
            assert len(by_path["/hook2"]["body"]["devices"]) == 2
            assert ["default"] in provider_calls
            assert [] in provider_calls
        finally:
            await dispatcher.stop()
            await runner.cleanup()

    async def test_start_periodic_and_stop(self):
        received = asyncio.Queue()

        def factory():
            async def handler(request):
                await request.read()
                await received.put(request.path)
                return web.Response(status=204)
            return handler

        runner, base = await start_http(factory)
        cfg = WebhookConfig(
            enabled=True, interval=0.02, timeout=0.5,
            targets=[WebhookTargetConfig(url=f"{base}/hook")])
        dispatcher = WebhookDispatcher(
            cfg, lambda devices: build_snapshot(FakeRegistry(), devices))
        try:
            assert dispatcher.running is False
            await dispatcher.start()
            assert dispatcher.running is True
            await asyncio.wait_for(received.get(), timeout=1.0)
            deadline = asyncio.get_running_loop().time() + 2.0
            while dispatcher.stats["success_count"] < 2:
                assert asyncio.get_running_loop().time() < deadline, \
                    f"定时推送未持续: {dispatcher.stats}"
                await asyncio.sleep(0.02)
            await dispatcher.stop()
            assert dispatcher.running is False
            assert dispatcher._session is None
        finally:
            await dispatcher.stop()
            await runner.cleanup()

    async def test_disabled_or_empty_does_not_start(self):
        dispatcher = WebhookDispatcher(
            WebhookConfig(enabled=False, targets=[WebhookTargetConfig(url="http://x")]),
            lambda devices: build_snapshot(FakeRegistry(), devices))
        await dispatcher.start()
        assert dispatcher.running is False
        empty = WebhookDispatcher(WebhookConfig(enabled=True, targets=[]),
                                  lambda devices: None)
        await empty.start()
        assert empty.running is False


class TestWebSocketServer:
    async def test_two_servers_filters_initial_state_and_get_state(self):
        port1, port2 = free_port(), free_port()
        cfg = WebSocketConfig(
            enabled=True, interval=10.0,
            servers=[
                WebSocketServerConfig(
                    host="127.0.0.1", port=port1, path="/ws1",
                    devices=["default"]),
                WebSocketServerConfig(
                    host="127.0.0.1", port=port2, path="/ws2",
                    devices=["desk"]),
            ])
        manager = WebSocketServerManager(
            cfg, lambda devices: build_snapshot(FakeRegistry(), devices))
        async with aiohttp.ClientSession() as session:
            try:
                await manager.start()
                assert manager.running is True
                assert len(manager.servers) == 2

                ws1 = await session.ws_connect(f"http://127.0.0.1:{port1}/ws1")
                ws2 = await session.ws_connect(f"http://127.0.0.1:{port2}/ws2")

                first = json.loads((await ws1.receive()).data)
                assert [d["device_id"] for d in first["devices"]] == ["default"]
                second = json.loads((await ws2.receive()).data)
                assert [d["device_id"] for d in second["devices"]] == ["desk"]

                await ws1.send_str(json.dumps({"type": "get_state"}))
                pulled = json.loads((await ws1.receive()).data)
                assert pulled["type"] == "charger_state"
                assert [d["device_id"] for d in pulled["devices"]] == ["default"]

                await ws1.send_str(json.dumps({"type": "ping"}))
                pong = json.loads((await ws1.receive()).data)
                assert pong["type"] == "pong"

                await ws1.send_str("not json")
                err = json.loads((await ws1.receive()).data)
                assert err["ok"] is False

                await ws1.send_str(json.dumps({"type": "nope"}))
                err2 = json.loads((await ws1.receive()).data)
                assert err2["ok"] is False

                # 状态变化后广播：两个服务端各自按设备过滤推送
                registry = FakeRegistry()
                registry.items[0].state.power = 66.0
                registry.items[1].state.power = 44.0
                provider = lambda devices: build_snapshot(registry, devices)
                manager._provider = provider
                for state in manager.servers:
                    state._provider = provider
                await manager.broadcast_once()
                up1 = json.loads((await ws1.receive()).data)
                up2 = json.loads((await ws2.receive()).data)
                assert up1["devices"][0]["ports"]["1"]["power"] == 66.0
                assert up2["devices"][0]["ports"]["1"]["power"] == 44.0

                await ws1.close()
                await ws2.close()
            finally:
                await manager.stop()
        assert manager.running is False
        assert manager.servers == []

    async def test_periodic_broadcast_and_stop_closes_clients(self):
        port = free_port()
        cfg = WebSocketConfig(
            enabled=True, interval=0.02,
            servers=[WebSocketServerConfig(host="127.0.0.1", port=port,
                                           path="/ws")])
        manager = WebSocketServerManager(
            cfg, lambda devices: build_snapshot(FakeRegistry(), devices))
        async with aiohttp.ClientSession() as session:
            try:
                await manager.start()
                ws = await session.ws_connect(f"http://127.0.0.1:{port}/ws")
                initial = json.loads((await ws.receive()).data)
                assert len(initial["devices"]) == 2
                periodic = json.loads(
                    (await asyncio.wait_for(ws.receive(), timeout=1.0)).data)
                assert periodic["type"] == "charger_state"
                await manager.stop()
                msg = await asyncio.wait_for(ws.receive(), timeout=1.0)
                assert msg.type in (aiohttp.WSMsgType.CLOSE,
                                    aiohttp.WSMsgType.CLOSING,
                                    aiohttp.WSMsgType.CLOSED)
                if msg.type == aiohttp.WSMsgType.CLOSE:
                    await ws.close()
            finally:
                await manager.stop()

    async def test_occupied_port_does_not_prevent_other_server(self):
        busy_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        busy_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        busy_sock.bind(("127.0.0.1", 0))
        busy_sock.listen(1)
        busy_port = busy_sock.getsockname()[1]
        good_port = free_port()
        cfg = WebSocketConfig(
            enabled=True, interval=10.0,
            servers=[
                WebSocketServerConfig(host="127.0.0.1", port=busy_port,
                                      path="/ws"),
                WebSocketServerConfig(host="127.0.0.1", port=good_port,
                                      path="/ws"),
            ])
        manager = WebSocketServerManager(
            cfg, lambda devices: build_snapshot(FakeRegistry(), devices))
        try:
            await manager.start()
            assert manager.running is True
            assert len(manager.servers) == 1
            assert manager.servers[0].config.port == good_port
        finally:
            busy_sock.close()
            await manager.stop()

    async def test_disabled_or_empty_does_not_start(self):
        manager = WebSocketServerManager(
            WebSocketConfig(enabled=False),
            lambda devices: build_snapshot(FakeRegistry(), devices))
        await manager.start()
        assert manager.running is False
        empty = WebSocketServerManager(
            WebSocketConfig(enabled=True, servers=[]),
            lambda devices: build_snapshot(FakeRegistry(), devices))
        await empty.start()
        assert empty.running is False
