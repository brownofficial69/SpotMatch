"""
End-to-end match flow.

These tests are the load-bearing ones — if test_full_match_flow passes,
it means: auth works, location bucketing works, the match scanner detects
co-located listeners, match persistence writes a row, the WS pub/sub
fan-out delivers SONG_MATCH events to both users.
"""
from __future__ import annotations

import asyncio
import json
import time
import uuid

import websockets
from sqlalchemy import select

from app.models import Match

WS_BASE = "ws://localhost:8000"
# Match scanner ticks every 20s; allow one full cycle + buffer.
MATCH_WAIT_SECONDS = 28


async def _seed_presence_for_match(
    redis_client, user_id: str, h3_cell: str, track_id: str
) -> None:
    """Mimic what the playback poller would write."""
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


async def _wait_for_match_event(ws) -> dict:
    raw = await asyncio.wait_for(ws.recv(), timeout=MATCH_WAIT_SECONDS)
    return json.loads(raw)


async def test_full_match_flow(
    http_client, redis_client, db_session, registered_user, second_user
):
    user_a, user_b = registered_user, second_user

    # Both users place themselves at the same coords (same H3 cell)
    coords = {"latitude": 51.5074, "longitude": -0.1278}
    ra = await http_client.post(
        "/api/v1/location", json=coords, headers=user_a["headers"]
    )
    rb = await http_client.post(
        "/api/v1/location", json=coords, headers=user_b["headers"]
    )
    assert ra.status_code == 200 and rb.status_code == 200
    bucket = ra.json()["bucket"]
    assert rb.json()["bucket"] == bucket

    # Seed both presences with the same track — bypasses real Spotify API
    track_id = f"test-track-{uuid.uuid4().hex[:8]}"
    await _seed_presence_for_match(redis_client, user_a["user_id"], bucket, track_id)
    await _seed_presence_for_match(redis_client, user_b["user_id"], bucket, track_id)

    # Connect both WebSockets and wait for SONG_MATCH
    url_a = f"{WS_BASE}/ws/{user_a['user_id']}?token={user_a['token']}"
    url_b = f"{WS_BASE}/ws/{user_b['user_id']}?token={user_b['token']}"

    async with websockets.connect(url_a) as ws_a, websockets.connect(url_b) as ws_b:
        # Give the WS pub/sub listener a beat to subscribe
        await asyncio.sleep(0.5)

        events = await asyncio.gather(
            _wait_for_match_event(ws_a),
            _wait_for_match_event(ws_b),
        )

    for ev in events:
        assert ev["event"] == "song_match"
        assert ev["payload"]["bucket"] == bucket
        assert ev["payload"]["track"]["internal_id"] == track_id

    # Each user sees the OTHER as the matched counterpart
    payload_a, payload_b = events[0]["payload"], events[1]["payload"]
    assert payload_a["matched_user_id"] == user_b["user_id"]
    assert payload_b["matched_user_id"] == user_a["user_id"]
    assert payload_a["match_id"] == payload_b["match_id"]

    # Match row was persisted
    result = await db_session.execute(
        select(Match).where(Match.id == uuid.UUID(payload_a["match_id"]))
    )
    match_row = result.scalar_one()
    assert match_row.track_internal_id == track_id
    assert match_row.h3_cell == bucket
    assert match_row.status == "pending"


async def test_match_response_lifecycle(
    http_client, redis_client, registered_user, second_user
):
    """Accept and decline transitions, plus the 409 on double-respond."""
    user_a, user_b = registered_user, second_user

    coords = {"latitude": 40.7128, "longitude": -74.0060}
    ra = await http_client.post(
        "/api/v1/location", json=coords, headers=user_a["headers"]
    )
    await http_client.post(
        "/api/v1/location", json=coords, headers=user_b["headers"]
    )
    bucket = ra.json()["bucket"]

    track_id = f"test-track-{uuid.uuid4().hex[:8]}"
    await _seed_presence_for_match(redis_client, user_a["user_id"], bucket, track_id)
    await _seed_presence_for_match(redis_client, user_b["user_id"], bucket, track_id)

    url_a = f"{WS_BASE}/ws/{user_a['user_id']}?token={user_a['token']}"
    async with websockets.connect(url_a) as ws_a:
        await asyncio.sleep(0.5)
        ev = await _wait_for_match_event(ws_a)

    match_id = ev["payload"]["match_id"]

    # First respond — accept
    r1 = await http_client.post(
        f"/api/v1/matches/{match_id}/respond",
        json={"action": "accepted"},
        headers=user_a["headers"],
    )
    assert r1.status_code == 200
    assert r1.json()["status"] == "accepted"

    # Second respond — 409
    r2 = await http_client.post(
        f"/api/v1/matches/{match_id}/respond",
        json={"action": "declined"},
        headers=user_a["headers"],
    )
    assert r2.status_code == 409

    # Match shows up in the list
    rl = await http_client.get("/api/v1/matches", headers=user_a["headers"])
    assert rl.status_code == 200
    ids = [m["id"] for m in rl.json()]
    assert match_id in ids
