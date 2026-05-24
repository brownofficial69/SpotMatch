"""
Block-flow test: if user A blocks user B, the match scanner must
suppress the SONG_MATCH broadcast even when both are co-located on the
same track.
"""
from __future__ import annotations

import asyncio
import time
import uuid

import pytest
import websockets

from app import state
from app.blocks import BlockMiddleware

WS_BASE = "ws://localhost:8000"


async def _seed_presence(redis_client, user_id, h3_cell, track_id):
    await redis_client.hset(
        f"presence:{user_id}",
        mapping={
            "h3_cell": h3_cell,
            "track_internal_id": track_id,
            "provider": "spotify",
            "updated_at": str(int(time.time())),
        },
    )
    await redis_client.expire(f"presence:{user_id}", 300)


async def test_block_suppresses_match(
    http_client, redis_client, db_session, registered_user, second_user
):
    user_a, user_b = registered_user, second_user

    # Seed the block via the production code path. BlockMiddleware reads
    # the shared `state.redis_client`, so wire it for this test process.
    state.redis_client = redis_client
    await BlockMiddleware.block_user(
        db_session,
        uuid.UUID(user_a["user_id"]),
        uuid.UUID(user_b["user_id"]),
    )

    # Co-locate + same track — would normally produce a match
    coords = {"latitude": 35.6762, "longitude": 139.6503}
    ra = await http_client.post(
        "/api/v1/location", json=coords, headers=user_a["headers"]
    )
    await http_client.post(
        "/api/v1/location", json=coords, headers=user_b["headers"]
    )
    bucket = ra.json()["bucket"]

    track_id = f"test-track-{uuid.uuid4().hex[:8]}"
    await _seed_presence(redis_client, user_a["user_id"], bucket, track_id)
    await _seed_presence(redis_client, user_b["user_id"], bucket, track_id)

    url_a = f"{WS_BASE}/ws/{user_a['user_id']}?token={user_a['token']}"
    async with websockets.connect(url_a) as ws_a:
        # Wait one full match-scanner cycle + buffer. No SONG_MATCH should arrive.
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(ws_a.recv(), timeout=28)
