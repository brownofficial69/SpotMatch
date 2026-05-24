from __future__ import annotations

from sqlalchemy.ext.asyncio import AsyncSession

from app import state


async def get_db() -> AsyncSession:
    async with state.session_factory() as session:
        yield session
