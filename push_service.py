"""定时 Webhook 推送与多实例 WebSocket 服务端。

两条出口共用同一份充电器快照格式（见 :func:`build_snapshot`）：

* :class:`WebhookDispatcher` —— 每 ``interval`` 秒向一个或多个 HTTP(S) 地址
  POST 一次 JSON 快照；单个目标失败只记日志/计数，不拖垮调度循环。
* :class:`WebSocketServerManager` —— 按配置启动 1..N 个独立监听端口的
  WebSocket 服务端；客户端连上立刻收到一帧当前快照，之后按 ``interval`` 秒
  广播最新快照，并支持发送 ``{"type": "get_state"}`` 主动拉取。

两个服务均只通过注入的 ``snapshot_provider(devices)`` 取数据，不直接 import
``ha_server``，因此可以在单元测试里用假 provider 独立验证。
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time

import aiohttp
from aiohttp import web, WSCloseCode, WSMsgType

_LOGGER = logging.getLogger(__name__)

SNAPSHOT_SCHEMA = 1
SNAPSHOT_TYPE = "charger_state"
USER_AGENT = "cuktech-ble-server"


def normalize_device_filter(devices) -> frozenset | None:
    """配置里的设备过滤 → None（全部）或 frozenset(device_id)。"""
    if not devices:
        return None
    if isinstance(devices, str):
        devices = [devices]
    devices = [str(d).strip() for d in devices if str(d).strip()]
    if not devices or "*" in devices:
        return None
    return frozenset(devices)


async def build_snapshot(registry, devices=None) -> dict:
    """把注册表里的充电器状态打成一份可直接 JSON 化的快照。

    ``registry`` 只需可迭代且每项有 ``device_id/name/mac/topics/state``，与
    ``ha_server.DeviceRegistry`` 同形；这里显式按 ``rt.state`` 取值（不能用
    上下文相关的 ``Server.state`` 属性，后台任务没有请求上下文）。
    """
    allowed = normalize_device_filter(devices)
    entries = []
    for rt in registry:
        if allowed is not None and rt.device_id not in allowed:
            continue
        state = await rt.state.to_dict()
        entry = {
            "device_id": rt.device_id,
            "name": rt.name,
            "mac": rt.mac,
            "topic_prefix": rt.topics.prefix,
        }
        entry.update(state)
        entries.append(entry)
    return {
        "type": SNAPSHOT_TYPE,
        "schema": SNAPSHOT_SCHEMA,
        "timestamp": int(time.time() * 1000),
        "devices": entries,
    }


def _json_bytes(payload: dict) -> bytes:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


class WebhookDispatcher:
    """按间隔把快照 POST 到一个或多个 webhook 目标。"""

    def __init__(self, config, snapshot_provider, *, log=None,
                 session_factory=None):
        self.config = config
        self._provider = snapshot_provider
        self._log = log or _LOGGER
        self._session_factory = session_factory or self._make_session
        self._session: aiohttp.ClientSession | None = None
        self._task: asyncio.Task | None = None
        self.stats = {
            "push_count": 0,
            "success_count": 0,
            "failure_count": 0,
            "last_push_at": None,
            "last_error": None,
        }

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    def _make_session(self) -> aiohttp.ClientSession:
        timeout = aiohttp.ClientTimeout(total=float(self.config.timeout))
        return aiohttp.ClientSession(timeout=timeout)

    async def start(self) -> None:
        if not self.config.enabled or not self.config.targets or self.running:
            return
        self._task = asyncio.create_task(self._run())
        self._log.info(
            "Webhook dispatcher started: %d target(s), interval=%ss",
            len(self.config.targets), self.config.interval)

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        session, self._session = self._session, None
        if session is not None and not session.closed:
            await session.close()

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = self._session_factory()
        return self._session

    async def _run(self) -> None:
        while True:
            try:
                await self.push_once()
            except asyncio.CancelledError:
                raise
            except Exception as e:      # 单轮异常不能让定时器死掉
                self._log.warning("Webhook push cycle failed: %s", e)
            await asyncio.sleep(float(self.config.interval))

    async def push_once(self) -> list[dict]:
        """立即推送一次；返回每个目标的结果（不抛异常）。"""
        results = await asyncio.gather(
            *(self._post_target(target) for target in self.config.targets),
            return_exceptions=True)
        normalized: list[dict] = []
        for target, result in zip(self.config.targets, results):
            if isinstance(result, BaseException):
                if isinstance(result, asyncio.CancelledError):
                    raise result
                result = {"url": target.url, "ok": False, "status": None,
                          "error": str(result)}
            normalized.append(result)
            self._record_result(result)
        self.stats["last_push_at"] = time.time()
        return normalized

    def _record_result(self, result: dict) -> None:
        self.stats["push_count"] += 1
        if result.get("ok"):
            self.stats["success_count"] += 1
        else:
            self.stats["failure_count"] += 1
            self.stats["last_error"] = {
                "url": result.get("url"),
                "error": result.get("error"),
                "at": time.time(),
            }
            self._log.warning(
                "Webhook push failed: url=%s status=%s error=%s",
                result.get("url"), result.get("status"), result.get("error"))

    async def _post_target(self, target) -> dict:
        try:
            snapshot = await self._provider(target.devices)
            body = _json_bytes(snapshot)
            headers = {
                "Content-Type": "application/json",
                "User-Agent": USER_AGENT,
            }
            headers.update(target.headers or {})
            session = await self._get_session()
            async with session.post(target.url, data=body, headers=headers) as resp:
                status = resp.status
                await resp.read()
            if not 200 <= status < 300:
                raise RuntimeError(f"HTTP {status}")
            return {"url": target.url, "ok": True, "status": status, "error": None}
        except asyncio.CancelledError:
            raise
        except Exception as e:
            return {"url": target.url, "ok": False, "status": None, "error": str(e)}


class _SocketServerState:
    """单个 WebSocket 服务端的运行期状态（路由、客户端集合、广播）。"""

    def __init__(self, config, snapshot_provider, *, log=None):
        self.config = config
        self._provider = snapshot_provider
        self._log = log or _LOGGER
        self._clients: dict[web.WebSocketResponse, asyncio.Lock] = {}
        self._clients_lock = asyncio.Lock()
        self.runner: web.AppRunner | None = None
        self.site: web.TCPSite | None = None

    @property
    def client_count(self) -> int:
        return len(self._clients)

    def make_app(self) -> web.Application:
        app = web.Application()
        app.router.add_get(self.config.path, self.handle)
        return app

    async def handle(self, request: web.Request) -> web.StreamResponse:
        ws = web.WebSocketResponse(heartbeat=30.0)
        await ws.prepare(request)
        async with self._clients_lock:
            self._clients[ws] = asyncio.Lock()
        try:
            await self._send_snapshot(ws)
            async for msg in ws:
                if msg.type == WSMsgType.TEXT:
                    await self._handle_client_text(ws, msg.data)
                elif msg.type == WSMsgType.ERROR:
                    break
        finally:
            async with self._clients_lock:
                self._clients.pop(ws, None)
            if not ws.closed:
                with contextlib.suppress(Exception):
                    await ws.close()
        return ws

    async def _handle_client_text(self, ws, text: str) -> None:
        try:
            payload = json.loads(text)
        except (ValueError, TypeError):
            await self._send_json(ws, {"ok": False, "error": "invalid JSON"})
            return
        if not isinstance(payload, dict):
            await self._send_json(ws, {"ok": False, "error": "message must be an object"})
            return
        kind = payload.get("type") or payload.get("command")
        if kind in ("get_state", "state", "snapshot"):
            await self._send_snapshot(ws)
        elif kind == "ping":
            await self._send_json(ws, {"type": "pong", "timestamp": int(time.time() * 1000)})
        else:
            await self._send_json(
                ws, {"ok": False, "error": "unknown command",
                     "supported": ["get_state", "ping"]})

    async def _snapshot_text(self) -> str:
        snapshot = await self._provider(self.config.devices)
        return _json_bytes(snapshot).decode("utf-8")

    async def _send_snapshot(self, ws) -> None:
        await self._send_text(ws, await self._snapshot_text())

    async def _send_json(self, ws, payload: dict) -> None:
        await self._send_text(ws, json.dumps(payload, ensure_ascii=False,
                                             separators=(",", ":")))

    async def _send_text(self, ws, text: str) -> None:
        lock = self._clients.get(ws)
        if lock is None:
            return
        async with lock:
            if ws.closed:
                raise ConnectionResetError("websocket is closed")
            await ws.send_str(text)

    async def broadcast(self) -> None:
        async with self._clients_lock:
            clients = list(self._clients)
        if not clients:
            return
        text = await self._snapshot_text()
        results = await asyncio.gather(
            *(self._send_text(ws, text) for ws in clients),
            return_exceptions=True)
        for ws, result in zip(clients, results):
            if isinstance(result, asyncio.CancelledError):
                raise result
            if isinstance(result, BaseException):
                self._log.debug(
                    "WebSocket client send failed on %s:%s: %s",
                    self.config.host, self.config.port, result)
                async with self._clients_lock:
                    self._clients.pop(ws, None)
                with contextlib.suppress(Exception):
                    await ws.close()

    async def close_clients(self) -> None:
        async with self._clients_lock:
            clients = list(self._clients)
            self._clients.clear()
        if not clients:
            return
        close_tasks = [
            ws.close(code=WSCloseCode.GOING_AWAY, message=b"Server shutdown")
            for ws in clients
        ]
        with contextlib.suppress(Exception):
            await asyncio.wait_for(
                asyncio.gather(*close_tasks, return_exceptions=True), timeout=2.0)


class WebSocketServerManager:
    """启动/停止 1..N 个独立端口的 WebSocket 服务端并定时广播。"""

    def __init__(self, config, snapshot_provider, *, log=None):
        self.config = config
        self._provider = snapshot_provider
        self._log = log or _LOGGER
        self._servers: list[_SocketServerState] = []
        self._task: asyncio.Task | None = None
        self._started = False

    @property
    def running(self) -> bool:
        return self._started

    @property
    def servers(self) -> list[_SocketServerState]:
        return list(self._servers)

    async def start(self) -> None:
        if not self.config.enabled or self._started:
            return
        self._started = True
        for server_cfg in self.config.servers:
            state = _SocketServerState(server_cfg, self._provider, log=self._log)
            runner = web.AppRunner(state.make_app(), access_log=None)
            try:
                await runner.setup()
                site = web.TCPSite(runner, server_cfg.host, server_cfg.port)
                await site.start()
            except Exception as e:
                self._log.error(
                    "WebSocket server failed to start on %s:%s: %s",
                    server_cfg.host, server_cfg.port, e)
                with contextlib.suppress(Exception):
                    await runner.cleanup()
                continue
            state.runner = runner
            state.site = site
            self._servers.append(state)
            self._log.info(
                "WebSocket server listening on ws://%s:%s%s (%s)",
                server_cfg.host, server_cfg.port, server_cfg.path,
                "all devices" if not server_cfg.devices else ",".join(server_cfg.devices))
        if self._servers:
            self._task = asyncio.create_task(self._broadcast_loop())
        else:
            self._started = False
            self._log.warning("No WebSocket server could be started")

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        servers, self._servers = self._servers, []
        self._started = False
        for state in servers:
            with contextlib.suppress(Exception):
                await state.close_clients()
            if state.runner is not None:
                with contextlib.suppress(Exception):
                    await state.runner.cleanup()
            self._log.info(
                "WebSocket server stopped: %s:%s",
                state.config.host, state.config.port)

    async def broadcast_once(self) -> None:
        results = await asyncio.gather(
            *(state.broadcast() for state in self._servers),
            return_exceptions=True)
        for state, result in zip(self._servers, results):
            if isinstance(result, asyncio.CancelledError):
                raise result
            if isinstance(result, BaseException):
                self._log.warning(
                    "WebSocket broadcast failed on %s:%s: %s",
                    state.config.host, state.config.port, result)

    async def _broadcast_loop(self) -> None:
        while True:
            await asyncio.sleep(float(self.config.interval))
            try:
                await self.broadcast_once()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self._log.warning("WebSocket broadcast cycle failed: %s", e)
