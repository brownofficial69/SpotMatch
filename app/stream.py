from __future__ import annotations

import asyncio
import json
import secrets

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app import state
from app.auth import get_current_user
from app.blocks import BlockMiddleware
from app.dependencies import get_db
from app.models import User

router = APIRouter(prefix="/api/v1/sync", tags=["Streaming"])


@router.post("/negotiate")
async def request_stream_ticket(
    match_id: str,
    target_user_id: str,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    is_blocked = await BlockMiddleware.is_blocked(
        db, str(current_user.id), target_user_id
    )
    if is_blocked:
        raise HTTPException(
            status_code=403, detail="Unauthorized to interact with this user."
        )

    ticket = secrets.token_urlsafe(32)
    channel_name = f"match_stream:{match_id}"
    await state.redis_client.setex(f"ticket:{ticket}", 30, channel_name)

    return {"ticket": ticket, "expires_in": 30}


async def sse_event_generator(ticket: str):
    ticket_key = f"ticket:{ticket}"
    channel_name = await state.redis_client.getdel(ticket_key)

    if not channel_name:
        yield "event: error\ndata: Invalid or consumed ticket\n\n"
        return

    pubsub = state.redis_client.pubsub()
    await pubsub.subscribe(channel_name)

    try:
        async for message in pubsub.listen():
            if message["type"] == "message":
                payload = json.loads(message["data"])

                if (
                    payload.get("type") == "control"
                    and payload.get("command") == "TERMINATE_STREAM"
                ):
                    yield 'event: system_halt\ndata: {"action": "disconnect", "retry": false}\n\n'
                    break

                yield f"event: playback_update\ndata: {json.dumps(payload)}\n\n"

    except asyncio.CancelledError:
        pass
    finally:
        await pubsub.unsubscribe(channel_name)


@router.get("/stream")
async def open_sse_stream(ticket: str):
    return StreamingResponse(
        sse_event_generator(ticket), media_type="text/event-stream"
    )
