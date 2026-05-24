from __future__ import annotations

import uuid

from sqlalchemy import and_, exists, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app import state
from app.models import UserBlock


class BlockMiddleware:
    @staticmethod
    async def block_user(
        db: AsyncSession, blocker_id: uuid.UUID, blocked_id: uuid.UUID
    ):
        new_block = UserBlock(blocker_id=blocker_id, blocked_id=blocked_id)
        db.add(new_block)
        await db.commit()

        blocker_key = f"bloom_blocks:{blocker_id}"
        blocked_key = f"bloom_blocks:{blocked_id}"

        for key in [blocker_key, blocked_key]:
            try:
                await state.redis_client.execute_command(
                    "BF.RESERVE", key, 0.001, 10000
                )
            except Exception:
                pass

        await state.redis_client.execute_command(
            "BF.ADD", blocker_key, str(blocked_id)
        )
        await state.redis_client.execute_command(
            "BF.ADD", blocked_key, str(blocker_id)
        )

        return True

    @staticmethod
    async def is_blocked(db: AsyncSession, user_a: str, user_b: str) -> bool:
        key_a = f"bloom_blocks:{user_a}"

        try:
            might_be_blocked = await state.redis_client.execute_command(
                "BF.EXISTS", key_a, user_b
            )
        except Exception:
            might_be_blocked = 0

        if not might_be_blocked:
            return False

        query = select(
            exists().where(
                or_(
                    and_(
                        UserBlock.blocker_id == uuid.UUID(user_a),
                        UserBlock.blocked_id == uuid.UUID(user_b),
                    ),
                    and_(
                        UserBlock.blocker_id == uuid.UUID(user_b),
                        UserBlock.blocked_id == uuid.UUID(user_a),
                    ),
                )
            )
        )
        result = await db.execute(query)
        return result.scalar()
