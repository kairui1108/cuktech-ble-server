"""Server 装配层集成：on_startup / on_shutdown 驱动 webhook 与 WebSocket。"""
import asyncio
import json
import socket
import sys
from pathlib import Path
from unittest.mock import patch

import aiohttp
from aiohttp import web
import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from config import config_from_mapping  # noqa: E402
from tests.conftest import (  # noqa: E402
    DEFAULT_PRIMARY_MAC, DEFAULT_PRIMARY_TOKEN,
)
from tests.golden_harness import golden_env, mock_request  # noqa: E402


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _config_mapping(tmp_path, *, webhook, websocket):
    return {
        "ble": {"mac": DEFAULT_PRIMARY_MAC, "token": DEFAULT_PRIMARY_TOKEN},
        "mqtt": {"enabled": False},
        "server": {
            "host": "127.0.0.1", "port": 18199, "log_level": "warning",
            "history_db_path": str(tmp_path / "history.db"),
            "startup_stagger_sec": 0,
        },
        "webhook": webhook,
        "websocket": websocket,
    }


async def test_on_startup_starts_and_on_shutdown_stops_push_services(tmp_path):
    import ha_server

    received = asyncio.Queue()

    async def hook_handler(request):
        await received.put(await request.json())
        return web.json_response({"ok": True})

    app = web.Application()
    app.router.add_post("/hook", hook_handler)
    app_runner = web.AppRunner(app)
    await app_runner.setup()
    app_site = web.TCPSite(app_runner, "127.0.0.1", 0)
    await app_site.start()
    http_port = app_site._server.sockets[0].getsockname()[1]
    ws_port = _free_port()

    cfg = config_from_mapping(_config_mapping(
        tmp_path,
        webhook={
            "enabled": True, "interval": 0.3, "timeout": 0.5,
            "targets": [{"url": f"http://127.0.0.1:{http_port}/hook",
                         "devices": ["default"]}],
        },
        websocket={
            "enabled": True, "interval": 0.05,
            "servers": [{"host": "127.0.0.1", "port": ws_port, "path": "/ws"}],
        },
    ))

    async def ble_start_stub(self):
        await asyncio.Event().wait()

    with patch.object(ha_server.BLEManager, "start", ble_start_stub):
        ha_server.reset_server()
        server = ha_server.Server(config=cfg)
        ha_server._server = server
        try:
            await ha_server.on_startup(None)
            assert server.webhook_dispatcher.running is True
            assert server.ws_manager.running is True

            payload = await asyncio.wait_for(received.get(), timeout=2.0)
            assert payload["type"] == "charger_state"
            assert [d["device_id"] for d in payload["devices"]] == ["default"]
            assert payload["devices"][0]["mac"] == DEFAULT_PRIMARY_MAC

            async with aiohttp.ClientSession() as session:
                ws = await session.ws_connect(f"http://127.0.0.1:{ws_port}/ws")
                msg = await asyncio.wait_for(ws.receive(), timeout=2.0)
                snap = json.loads(msg.data)
                assert [d["device_id"] for d in snap["devices"]] == ["default"]
                await ws.send_str(json.dumps({"type": "get_state"}))
                pulled = json.loads(
                    (await asyncio.wait_for(ws.receive(), timeout=2.0)).data)
                assert pulled["type"] == "charger_state"
                await ws.close()

            await ha_server.on_shutdown(None)
            assert server.webhook_dispatcher.running is False
            assert server.ws_manager.running is False
            assert server.ws_manager.servers == []
        finally:
            await server.stop_push_services()
            ha_server.reset_server()
            await app_runner.cleanup()


async def test_server_init_creates_push_services_from_config(tmp_path):
    import ha_server

    cfg = config_from_mapping(_config_mapping(
        tmp_path, webhook={"enabled": False}, websocket={"enabled": False}))
    ha_server.reset_server()
    try:
        server = ha_server.Server(config=cfg)
        assert isinstance(server.webhook_dispatcher, type(server.webhook_dispatcher))
        assert server.webhook_dispatcher.config is cfg.webhook
        assert server.ws_manager.config is cfg.websocket
        assert server.webhook_dispatcher.config.enabled is False
        assert server.ws_manager.config.enabled is False
        await server.stop_push_services()
    finally:
        ha_server.reset_server()


class TestConfigSavePassThrough:
    async def test_webhook_and_websocket_sections_saved_and_validated(
            self, monkeypatch):
        async with golden_env(mqtt_enabled=False) as env:
            server = env.server
            monkeypatch.setattr(server, "_delayed_restart",
                                lambda: asyncio.sleep(0))

            async def save(payload):
                req = mock_request("POST", "/api/config")

                async def _json():
                    return payload
                req.json = _json
                return await server.handle_config_save(req)

            good = {"config": {
                "webhook": {
                    "enabled": True, "interval": 5, "timeout": 2,
                    "targets": [{"url": "http://127.0.0.1:9000/hook",
                                 "devices": ["default"]}],
                },
                "websocket": {
                    "enabled": True, "interval": 2,
                    "servers": [{"host": "127.0.0.1", "port": 18765,
                                 "path": "/charger"}],
                },
            }}
            resp = await save(good)
            assert resp.status == 200, resp.body
            import yaml
            saved = yaml.safe_load(Path(env.config_path).read_text())
            assert saved["webhook"]["targets"][0]["url"] == "http://127.0.0.1:9000/hook"
            assert saved["websocket"]["servers"][0]["port"] == 18765
            parsed = config_from_mapping(saved)
            assert parsed.webhook.enabled is True
            assert parsed.websocket.servers[0].path == "/charger"

            before = Path(env.config_path).read_text()
            bad = {"config": {"websocket": {
                "enabled": True,
                "servers": [{"port": 18765}, {"port": 18765}],
            }}}
            resp = await save(bad)
            assert resp.status == 400
            assert "重复" in json.loads(resp.body)["error"]
            assert Path(env.config_path).read_text() == before


async def test_config_get_exposes_masked_webhook_and_save_restores_headers(
        monkeypatch):
    import ha_server
    import yaml
    from config import WebhookConfig, WebhookTargetConfig

    async with golden_env(mqtt_enabled=False) as env:
        server = env.server
        monkeypatch.setattr(server, "_delayed_restart",
                            lambda: asyncio.sleep(0))
        targets = [{
            "url": "http://127.0.0.1:9000/hook",
            "headers": {"Authorization": "Bearer secret-token",
                        "X-Short": "short"},
            "devices": [],
        }]
        server.config.webhook = WebhookConfig(
            enabled=True, interval=5.0, timeout=2.0,
            targets=[WebhookTargetConfig(**targets[0])])
        cfg_path = Path(env.config_path)
        existing = yaml.safe_load(cfg_path.read_text())
        existing["webhook"] = {
            "enabled": True, "interval": 5.0, "timeout": 2.0, "targets": targets,
        }
        cfg_path.write_text(yaml.safe_dump(existing))

        resp = await server.handle_config_get(mock_request("GET", "/api/config"))
        body = json.loads(resp.body)
        wh = body["config"]["webhook"]
        assert wh["enabled"] is True
        assert wh["targets"][0]["url"] == "http://127.0.0.1:9000/hook"
        assert wh["targets"][0]["devices"] == []
        masked = wh["targets"][0]["headers"]
        assert "****" in masked["Authorization"]
        assert masked["Authorization"] != "Bearer secret-token"
        assert masked["X-Short"] == "****"
        assert body["config"]["websocket"]["servers"] == []

        # 原样回传 GET 拿到的配置（仅改 interval）：header 明文必须从盘上恢复
        req = mock_request("POST", "/api/config")

        async def _json():
            return {"config": {"webhook": {**wh, "interval": 7.0}}}
        req.json = _json
        resp = await server.handle_config_save(req)
        assert resp.status == 200, resp.body
        saved = yaml.safe_load(cfg_path.read_text())["webhook"]
        assert saved["interval"] == 7.0
        assert saved["targets"][0]["headers"] == {
            "Authorization": "Bearer secret-token", "X-Short": "short"}

        # 新目标上残留的打码值没有旧值可恢复 → 丢弃，不写 "****" 到 YAML
        restored = ha_server.Server._restore_masked_webhook_headers(
            [{"url": "http://old", "headers": {"Authorization": "Bearer real"}}],
            [{"url": "http://new",
              "headers": {"Authorization": "****", "X-New": "ok"}}])
        assert restored[0]["headers"] == {"X-New": "ok"}
