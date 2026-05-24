from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import redis.asyncio as aioredis
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

redis_client: "aioredis.Redis | None" = None
session_factory: "async_sessionmaker[AsyncSession] | None" = None
