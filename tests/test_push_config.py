"""Webhook / WebSocket 推送配置解析与校验测试。"""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from config import (  # noqa: E402
    config_from_mapping, WebhookConfig, WebhookTargetConfig,
    WebSocketConfig, WebSocketServerConfig,
)


def _base(**extra):
    mapping = {
        "ble": {"mac": "AA:BB:CC:DD:EE:01", "token": "0011223344556677"},
        "server": {"port": 8199},
    }
    mapping.update(extra)
    return mapping


class TestPushDefaults:
    def test_defaults_are_disabled(self):
        cfg = config_from_mapping(_base())
        assert cfg.webhook == WebhookConfig()
        assert cfg.websocket == WebSocketConfig()
        assert cfg.webhook.enabled is False
        assert cfg.websocket.enabled is False
        assert cfg.webhook.interval == 10.0
        assert cfg.webhook.timeout == 5.0
        assert cfg.websocket.interval == 1.0

    def test_empty_sections_accepted(self):
        cfg = config_from_mapping(_base(webhook=None, websocket=""))
        assert cfg.webhook.enabled is False
        assert cfg.websocket.enabled is False


class TestWebhookConfig:
    def test_multiple_targets_with_headers_and_device_filter(self):
        cfg = config_from_mapping(_base(
            devices=[{
                "id": "desk", "mac": "AA:BB:CC:DD:EE:02",
                "token": "ffeeddccbbaa9988",
            }],
            webhook={
                "enabled": True,
                "interval": 2.5,
                "timeout": 1.5,
                "targets": [
                    {"url": "http://127.0.0.1:18080/hook",
                     "headers": {"X-Token": "abc", "Accept": "application/json"},
                     "devices": ["desk"]},
                    "https://example.com/charger",
                    {"url": "https://example.com/all", "devices": ["*"]},
                ],
            },
        ))
        wh = cfg.webhook
        assert wh.enabled is True
        assert wh.interval == 2.5
        assert wh.timeout == 1.5
        assert len(wh.targets) == 3
        assert wh.targets[0] == WebhookTargetConfig(
            url="http://127.0.0.1:18080/hook",
            headers={"X-Token": "abc", "Accept": "application/json"},
            devices=["desk"],
        )
        assert wh.targets[1].url == "https://example.com/charger"
        assert wh.targets[1].devices == []
        assert wh.targets[2].devices == ["*"]

    @pytest.mark.parametrize("targets,enabled,needle", [
        ([], True, "未配置任何"),
        (["ftp://example.com/x"], False, "url 非法"),
        (["not-a-url"], False, "url 非法"),
        ([{"headers": {"A": "B"}}], False, "url 非法"),
        ([{"url": "http://x", "headers": ["bad"]}], False, "必须是映射"),
        ([{"url": "http://x", "devices": ["ghost"]}], False, "未知设备"),
        ([{"url": "http://x", "devices": ["*", "default"]}], False, "不能与具体设备混用"),
        ([{"url": "http://x", "devices": [""]}], False, "非空设备 id"),
        ([123], False, "必须是映射"),
    ])
    def test_invalid_targets_rejected(self, targets, enabled, needle):
        with pytest.raises(ValueError, match=needle):
            config_from_mapping(_base(webhook={
                "enabled": enabled, "targets": targets,
            }))

    @pytest.mark.parametrize("field,value", [
        ("interval", 0), ("interval", -1), ("interval", "abc"),
        ("timeout", 0), ("timeout", "nan"), ("enabled", "maybe"),
    ])
    def test_invalid_scalars_rejected(self, field, value):
        with pytest.raises(ValueError):
            config_from_mapping(_base(webhook={field: value}))

    def test_webhook_section_must_be_mapping(self):
        with pytest.raises(ValueError, match="`webhook` 必须是映射"):
            config_from_mapping(_base(webhook=["bad"]))

    def test_targets_must_be_list(self):
        with pytest.raises(ValueError, match="`webhook.targets` 必须是列表"):
            config_from_mapping(_base(webhook={"targets": {"url": "http://x"}}))


class TestWebSocketConfig:
    def test_multiple_servers_and_normalized_path(self):
        cfg = config_from_mapping(_base(
            devices=[{
                "id": "desk", "mac": "AA:BB:CC:DD:EE:02",
                "token": "ffeeddccbbaa9988",
            }],
            websocket={
                "enabled": True,
                "interval": 3,
                "servers": [
                    {"host": "127.0.0.1", "port": 8765, "path": "ws",
                     "devices": ["default"]},
                    {"port": 8766, "path": "/data/", "devices": ["desk"]},
                ],
            },
        ))
        ws = cfg.websocket
        assert ws.enabled is True
        assert ws.interval == 3.0
        assert len(ws.servers) == 2
        assert ws.servers[0] == WebSocketServerConfig(
            host="127.0.0.1", port=8765, path="/ws", devices=["default"])
        assert ws.servers[1] == WebSocketServerConfig(
            host="0.0.0.0", port=8766, path="/data", devices=["desk"])

    @pytest.mark.parametrize("servers,enabled,needle", [
        ([], True, "未配置任何"),
        ([{"port": 8199}], False, "主 HTTP 服务端口冲突"),
        ([{"port": 8765}, {"port": 8765}], False, "重复"),
        ([{"port": 0}], False, "1-65535"),
        ([{"port": 70000}], False, "1-65535"),
        ([{"port": "abc"}], False, "1-65535"),
        ([{"port": True}], False, "1-65535"),
        ([{"port": 8765, "devices": ["ghost"]}], False, "未知设备"),
        ([{"port": 8765, "path": "/bad path"}], False, "不能包含空格或花括号"),
        ([{"port": 8765, "path": "/{x}"}], False, "不能包含空格或花括号"),
        (["http://x"], False, "必须是映射"),
    ])
    def test_invalid_servers_rejected(self, servers, enabled, needle):
        with pytest.raises(ValueError, match=needle):
            config_from_mapping(_base(websocket={
                "enabled": enabled, "servers": servers,
            }))

    def test_servers_must_be_list(self):
        with pytest.raises(ValueError, match="`websocket.servers` 必须是列表"):
            config_from_mapping(_base(websocket={"servers": {"port": 8765}}))

    def test_interval_must_be_positive(self):
        with pytest.raises(ValueError, match="必须大于 0"):
            config_from_mapping(_base(websocket={"interval": 0}))
