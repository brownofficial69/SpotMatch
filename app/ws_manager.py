from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone

from fastapi import WebSocket, WebSocketDisconnect
from starlette.websockets import WebSocketState

from app.schemas import WSEnvelope, WSEventType

logger = logging.getLogger(__name__)

WS_USER_CHANNEL_PREFIX = "ws:user:"
WS_USER_CHANNEL_PATTERN = f"{WS_USER_CHANNEL_PREFIX}*"


class ConnectionManager:
    """
    In-process WebSocket registry with Redis pub/sub fan-out.

    Outbound messages are always published to `ws:user:{user_id}`. Each worker
    pattern-subscribes to `ws:user:*` and delivers only to its locally-held
    connections. This means the same code path works for 1 worker or N — a
    match detected by worker A reaches user X regardless of which worker
    holds their socket.

    Falls back to local-only delivery if no redis_client is supplied (tests).
    """

    def __init__(self, redis_client=None) -> None:
        self._connections: dict[str, WebSocket] = {}
        self._lock = asyncio.Lock()
        self._redis = redis_client
        self._pubsub = None
        self._listener_task: asyncio.Task | None = None

    # -------------------------------------------------------------------------
    # Pub/sub listener lifecycle
    # -------------------------------------------------------------------------

    async def start_listener(self) -> None:
        if self._redis is None:
            logger.info("ConnectionManager: no redis client — local-only delivery")
            return
        self._pubsub = self._redis.pubsub()
        await self._pubsub.psubscribe(WS_USER_CHANNEL_PATTERN)
        self._listener_task = asyncio.create_task(self._listen_loop())
        logger.info("ConnectionManager listener started on %s", WS_USER_CHANNEL_PATTERN)

    async def stop_listener(self) -> None:
        if self._listener_task:
            self._listener_task.cancel()
            try:
                await self._listener_task
            except (asyncio.CancelledError, Exception):
                pass
            self._listener_task = None
        if self._pubsub:
            try:
                await self._pubsub.punsubscribe(WS_USER_CHANNEL_PATTERN)
                await self._pubsub.aclose()
            except Exception:
                pass
            self._pubsub = None
        logger.info("ConnectionManager listener stopped")

    async def _listen_loop(self) -> None:
        assert self._pubsub is not None
        try:
            async for message in self._pubsub.listen():
                if message.get("type") != "pmessage":
                    continue
                channel: str = message["channel"]
                if not channel.startswith(WS_USER_CHANNEL_PREFIX):
                    continue
                user_id = channel[len(WS_USER_CHANNEL_PREFIX):]
                if user_id not in self._connections:
                    # Another worker holds this socket — drop on the floor.
                    continue
                await self._send_local(user_id, message["data"])
        except asyncio.CancelledError:
            return
        except Exception:
            logger.exception("ConnectionManager listen loop crashed")

    # -------------------------------------------------------------------------
    # Connection registry
    # -------------------------------------------------------------------------

    async def connect(self, user_id: str, ws: WebSocket) -> None:
        await ws.accept()
        async with self._lock:
            existing = self._connections.get(user_id)
            if existing is not None:
                await self._safe_close(existing, reason="superseded")
            self._connections[user_id] = ws
        logger.info("WS connected: %s  (total: %d)", user_id, len(self._connections))

    async def disconnect(self, user_id: str) -> None:
        async with self._lock:
            ws = self._connections.pop(user_id, None)
        if ws:
            await self._safe_close(ws, reason="disconnect")
        logger.info(
            "WS disconnected: %s  (total: %d)", user_id, len(self._connections)
        )

    def is_connected(self, user_id: str) -> bool:
        return user_id in self._connections

    @property
    def active_user_ids(self) -> set[str]:
        return set(self._connections.keys())

    @property
    def connection_count(self) -> int:
        return len(self._connections)

    # -------------------------------------------------------------------------
    # Outbound message paths
    # -------------------------------------------------------------------------

    async def send_to_user(self, user_id: str, envelope: WSEnvelope) -> bool:
        """
        Best-effort delivery via Redis pub/sub. Returns True if the message
        was successfully published (or sent locally when no redis is wired);
        we cannot confirm cross-worker delivery without an ACK channel.
        """
        payload = envelope.model_dump_json()
        if self._redis is None:
            return await self._send_local(user_id, payload)
        try:
            await self._redis.publish(f"{WS_USER_CHANNEL_PREFIX}{user_id}", payload)
            return True
        except Exception:
            logger.debug("Publish failed for user %s", user_id, exc_info=True)
            return False

    async def send_to_users(
        self, user_ids: set[str], envelope: WSEnvelope
    ) -> dict[str, bool]:
        tasks = {
            uid: asyncio.create_task(self.send_to_user(uid, envelope))
            for uid in user_ids
        }
        results: dict[str, bool] = {}
        for uid, task in tasks.items():
            try:
                results[uid] = await task
            except Exception:
                results[uid] = False
        return results

    async def broadcast_match(
        self,
        user_a: str,
        user_b: str,
        match_id: str,
        track_data: dict,
        bucket: str,
    ) -> None:
        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)

        for recipient, counterpart in [(user_a, user_b), (user_b, user_a)]:
            envelope = WSEnvelope(
                event=WSEventType.SONG_MATCH,
                payload={
                    "match_id": match_id,
                    "matched_user_id": counterpart,
                    "track": track_data,
                    "bucket": bucket,
                },
                server_ts=now_ms,
            )
            await self.send_to_user(recipient, envelope)

    # -------------------------------------------------------------------------
    # Internal helpers
    # -------------------------------------------------------------------------

    async def _send_local(self, user_id: str, payload: str) -> bool:
        async with self._lock:
            ws = self._connections.get(user_id)
        if ws is None:
            return False
        try:
            await ws.send_text(payload)
            return True
        except (WebSocketDisconnect, RuntimeError):
            await self.disconnect(user_id)
            return False
        except Exception:
            logger.debug("Local send failed for %s", user_id, exc_info=True)
            return False

    @staticmethod
    async def _safe_close(ws: WebSocket, reason: str = "") -> None:
        try:
            if ws.client_state == WebSocketState.CONNECTED:
                await ws.close(code=1000, reason=reason)
        except Exception:
            pass
