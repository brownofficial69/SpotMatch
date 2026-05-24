"""
Integration test fixtures.

Tests run against a live stack — bring it up with:
    docker compose up -d
    docker compose exec api alembic upgrade head

Each test gets a clean DB + Redis via the autouse `clean_state` fixture.
"""
from __future__ import annotations

import os
import uuid

import httpx
import pytest
import pytest_asyncio
import redis.asyncio as aioredis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

BASE_URL = os.getenv("TEST_BASE_URL", "http://localhost:8000")
WS_BASE_URL = os.getenv("TEST_WS_BASE_URL", "ws://localhost:8000")
DATABASE_URL = os.environ["DATABASE_URL"]
REDIS_URL = os.environ["REDIS_URL"]


@pytest_asyncio.fixture
async def http_client():
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=10.0) as client:
        yield client


@pytest_asyncio.fixture
async def db_engine():
    engine = create_async_engine(DATABASE_URL, echo=False)
    yield engine
    await engine.dispose()


@pytest_asyncio.fixture
async def db_session(db_engine) -> AsyncSession:
    factory = async_sessionmaker(db_engine, expire_on_commit=False, class_=AsyncSession)
    async with factory() as session:
        yield session


@pytest_asyncio.fixture
async def redis_client():
    client = aioredis.from_url(REDIS_URL, encoding="utf-8", decode_responses=True)
    yield client
    await client.aclose()


@pytest_asyncio.fixture(autouse=True)
async def clean_state(db_engine, redis_client):
    """Wipe DB + Redis before each test."""
    async with db_engine.begin() as conn:
        await conn.execute(
            text("TRUNCATE matches, spotify_oauth_tokens, user_blocks, users CASCADE")
        )
    await redis_client.flushdb()
    yield


@pytest_asyncio.fixture
async def registered_user(http_client) -> dict:
    """Register a fresh user and return its id + access token."""
    email = f"user-{uuid.uuid4().hex[:8]}@example.com"
    password = "test-password-123"
    resp = await http_client.post(
        "/api/v1/auth/register",
        json={"email": email, "password": password},
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    return {
        "user_id": body["user_id"],
        "token": body["access_token"],
        "email": email,
        "password": password,
        "headers": {"Authorization": f"Bearer {body['access_token']}"},
    }


@pytest_asyncio.fixture
async def second_user(http_client) -> dict:
    email = f"user-{uuid.uuid4().hex[:8]}@example.com"
    password = "test-password-123"
    resp = await http_client.post(
        "/api/v1/auth/register",
        json={"email": email, "password": password},
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    return {
        "user_id": body["user_id"],
        "token": body["access_token"],
        "email": email,
        "password": password,
        "headers": {"Authorization": f"Bearer {body['access_token']}"},
    }
