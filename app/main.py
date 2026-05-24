from __future__ import annotations

import logging
import os
import uuid
from contextlib import asynccontextmanager

import redis.asyncio as aioredis
from fastapi import Depends, FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app import state
from app.auth import (
    create_access_token,
    get_current_user,
    get_user_from_token_str,
    hash_password,
    verify_password,
)
from app.dependencies import get_db
from app.geo_cluster import GeoClusterManager
from app.match_engine import MatchEngine
from app.models import Match, MatchStatus, User
from app.observability import (
    GEO_BUCKETS_ACTIVE,
    WS_CONNECTIONS_ACTIVE,
    configure_structlog,
)
from app.rate_limiter import limiter
from app.schemas import (
    AppleMusicAuthRequest,
    AuthResponse,
    LocationUpdate,
    LoginRequest,
    MatchRespondRequest,
    MatchResponse,
    RegisterRequest,
    SpotifyAuthStartResponse,
    SpotifyCallbackRequest,
    TokenPairResponse,
)
from app.spotify_oauth import SpotifyOAuthError, SpotifyOAuthManager
from app.ws_manager import ConnectionManager

configure_structlog()
logger = logging.getLogger(__name__)

geo_manager: GeoClusterManager | None = None
ws_manager: ConnectionManager | None = None
oauth_manager: SpotifyOAuthManager | None = None
match_engine: MatchEngine | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global geo_manager, ws_manager, oauth_manager, match_engine

    database_url = os.getenv("DATABASE_URL")
    redis_url = os.getenv("REDIS_URL")

    db_engine = create_async_engine(
        database_url, echo=False, pool_size=10, max_overflow=20
    )
    state.redis_client = aioredis.from_url(
        redis_url, encoding="utf-8", decode_responses=True
    )
    state.session_factory = async_sessionmaker(
        db_engine, expire_on_commit=False, class_=AsyncSession
    )

    geo_manager = GeoClusterManager(state.redis_client)
    ws_manager = ConnectionManager(redis_client=state.redis_client)
    oauth_manager = SpotifyOAuthManager(state.redis_client)
    match_engine = MatchEngine(
        redis_client=state.redis_client,
        geo=geo_manager,
        ws=ws_manager,
        oauth=oauth_manager,
        session_factory=state.session_factory,
    )

    await ws_manager.start_listener()
    match_engine.start()
    logger.info("All subsystems initialised — match engine running")

    yield

    await match_engine.stop()
    await ws_manager.stop_listener()
    await db_engine.dispose()
    await state.redis_client.aclose()


app = FastAPI(
    title="Music Match Streaming API",
    version="2.0.0",
    lifespan=lifespan,
)


# ---------------------------------------------------------------------------
# Auth — register / login
# ---------------------------------------------------------------------------

@app.post("/api/v1/auth/register", response_model=AuthResponse, tags=["Auth"])
async def register(body: RegisterRequest, db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(User).where(User.email == body.email))
    if result.scalar_one_or_none():
        raise HTTPException(status_code=409, detail="Email already registered")
    user = User(email=body.email, password_hash=hash_password(body.password))
    db.add(user)
    await db.commit()
    return AuthResponse(
        access_token=create_access_token(user.id), user_id=str(user.id)
    )


@app.post("/api/v1/auth/login", response_model=AuthResponse, tags=["Auth"])
async def login(body: LoginRequest, db: AsyncSession = Depends(get_db)):
    result = await db.execute(select(User).where(User.email == body.email))
    user = result.scalar_one_or_none()
    if not user or not user.password_hash or not verify_password(body.password, user.password_hash):
        raise HTTPException(status_code=401, detail="Invalid credentials")
    return AuthResponse(
        access_token=create_access_token(user.id), user_id=str(user.id)
    )


# ---------------------------------------------------------------------------
# Auth — Spotify OAuth
# ---------------------------------------------------------------------------

@app.post(
    "/api/v1/auth/spotify/start",
    response_model=SpotifyAuthStartResponse,
    tags=["Auth"],
)
async def spotify_auth_start(current_user: User = Depends(get_current_user)):
    await limiter.enforce(
        f"rate:oauth_start:{current_user.id}", capacity=3, refill_rate=0.05
    )
    try:
        result = await oauth_manager.create_authorization_url(current_user.id)
        return SpotifyAuthStartResponse(**result)
    except RuntimeError as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.post(
    "/api/v1/auth/spotify/callback",
    response_model=TokenPairResponse,
    tags=["Auth"],
)
async def spotify_auth_callback(
    body: SpotifyCallbackRequest,
    db: AsyncSession = Depends(get_db),
):
    try:
        result = await oauth_manager.exchange_code(body.code, body.state, db)
        return TokenPairResponse(
            access_token_preview=result["access_token_preview"],
            expires_at=result["expires_at"],
        )
    except SpotifyOAuthError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


# ---------------------------------------------------------------------------
# Auth — Apple Music (Feature 3)
# ---------------------------------------------------------------------------

@app.post("/api/v1/auth/apple-music", tags=["Auth"])
async def apple_music_auth(
    body: AppleMusicAuthRequest,
    current_user: User = Depends(get_current_user),
):
    presence_key = f"presence:{current_user.id}"
    await state.redis_client.hset(
        presence_key, "apple_user_token", body.user_token
    )
    return {"status": "stored"}


# ---------------------------------------------------------------------------
# Location (Feature 5 — rate limited)
# ---------------------------------------------------------------------------

@app.post("/api/v1/location", tags=["Geo"])
async def update_location(
    payload: LocationUpdate,
    current_user: User = Depends(get_current_user),
):
    await limiter.enforce(
        f"rate:location:{current_user.id}", capacity=6, refill_rate=0.1
    )
    if payload.is_null_island():
        raise HTTPException(
            status_code=422,
            detail="Null-island coordinates rejected — GPS not ready",
        )

    transition = await geo_manager.update_user_location(
        user_id=str(current_user.id),
        lat=payload.latitude,
        lon=payload.longitude,
    )

    return {"bucket": transition.new_bucket, "changed": transition.changed}


# ---------------------------------------------------------------------------
# WebSocket (Feature 1 — authenticated)
# ---------------------------------------------------------------------------

@app.websocket("/ws/{user_id}")
async def websocket_endpoint(
    ws: WebSocket, user_id: str, token: str = Query(...)
):
    async with state.session_factory() as db:
        try:
            user = await get_user_from_token_str(token, db)
        except HTTPException:
            await ws.close(code=1008, reason="Unauthorized")
            return

    if str(user.id) != user_id:
        await ws.close(code=1008, reason="User ID mismatch")
        return

    await ws_manager.connect(user_id, ws)
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        pass
    except Exception:
        logger.debug("WS error for %s", user_id, exc_info=True)
    finally:
        await ws_manager.disconnect(user_id)
        await geo_manager.remove_user(user_id)


# ---------------------------------------------------------------------------
# Matches (Feature 4)
# ---------------------------------------------------------------------------

@app.get("/api/v1/matches", response_model=list[MatchResponse], tags=["Matches"])
async def list_matches(
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    result = await db.execute(
        select(Match)
        .where(
            or_(
                Match.user_a_id == current_user.id,
                Match.user_b_id == current_user.id,
            )
        )
        .order_by(Match.created_at.desc())
        .limit(50)
    )
    return result.scalars().all()


@app.post("/api/v1/matches/{match_id}/respond", tags=["Matches"])
async def respond_to_match(
    match_id: uuid.UUID,
    body: MatchRespondRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    result = await db.execute(select(Match).where(Match.id == match_id))
    match = result.scalar_one_or_none()
    if not match:
        raise HTTPException(status_code=404, detail="Match not found")
    if current_user.id not in (match.user_a_id, match.user_b_id):
        raise HTTPException(status_code=403, detail="Not your match")
    if match.status != MatchStatus.pending.value:
        raise HTTPException(status_code=409, detail="Match already responded to")
    match.status = body.action
    await db.commit()
    return {"match_id": str(match_id), "status": match.status}


# ---------------------------------------------------------------------------
# SSE stream router
# ---------------------------------------------------------------------------

from app.stream import router as stream_router  # noqa: E402

app.include_router(stream_router)


# ---------------------------------------------------------------------------
# Health
# ---------------------------------------------------------------------------

@app.get("/health", tags=["Ops"])
async def health():
    ws_count = ws_manager.connection_count if ws_manager else 0
    buckets = await geo_manager.get_active_buckets() if geo_manager else set()
    WS_CONNECTIONS_ACTIVE.set(ws_count)
    GEO_BUCKETS_ACTIVE.set(len(buckets))
    return {
        "status": "ok",
        "websocket_connections": ws_count,
        "active_geo_buckets": len(buckets),
    }


@app.get("/metrics", tags=["Ops"])
async def metrics():
    ws_count = ws_manager.connection_count if ws_manager else 0
    buckets = await geo_manager.get_active_buckets() if geo_manager else set()
    WS_CONNECTIONS_ACTIVE.set(ws_count)
    GEO_BUCKETS_ACTIVE.set(len(buckets))
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)
