from __future__ import annotations

import logging
import time
from dataclasses import dataclass

import h3

logger = logging.getLogger(__name__)

H3_BUCKET_RESOLUTION = 5
PRESENCE_TTL_SECONDS = 300


@dataclass(frozen=True, slots=True)
class BucketTransition:
    user_id: str
    old_bucket: str | None
    new_bucket: str
    changed: bool


class GeoClusterManager:
    def __init__(self, redis_client):
        self._redis = redis_client

    async def update_user_location(
        self,
        user_id: str,
        lat: float,
        lon: float,
    ) -> BucketTransition:
        new_cell = h3.latlng_to_cell(lat, lon, H3_BUCKET_RESOLUTION)
        presence_key = f"presence:{user_id}"
        bucket_key = f"geo:bucket:{new_cell}"

        old_cell = await self._redis.hget(presence_key, "h3_cell")
        changed = old_cell != new_cell

        pipe = self._redis.pipeline(transaction=True)

        if changed and old_cell:
            old_bucket_key = f"geo:bucket:{old_cell}"
            pipe.srem(old_bucket_key, user_id)

        pipe.sadd(bucket_key, user_id)

        now_ts = str(int(time.time()))
        pipe.hset(
            presence_key,
            mapping={
                "h3_cell": new_cell,
                "updated_at": now_ts,
            },
        )
        pipe.expire(presence_key, PRESENCE_TTL_SECONDS)
        pipe.sadd("geo:active_buckets", new_cell)

        await pipe.execute()

        if changed and old_cell:
            await self._maybe_prune_bucket(old_cell)

        return BucketTransition(
            user_id=user_id,
            old_bucket=old_cell,
            new_bucket=new_cell,
            changed=changed,
        )

    async def set_user_track(
        self,
        user_id: str,
        track_internal_id: str | None,
        provider: str | None,
    ) -> None:
        presence_key = f"presence:{user_id}"
        mapping: dict[str, str] = {"updated_at": str(int(time.time()))}

        if track_internal_id:
            mapping["track_internal_id"] = track_internal_id
            mapping["provider"] = provider or ""
        else:
            mapping["track_internal_id"] = ""
            mapping["provider"] = ""

        pipe = self._redis.pipeline(transaction=False)
        pipe.hset(presence_key, mapping=mapping)
        pipe.expire(presence_key, PRESENCE_TTL_SECONDS)
        await pipe.execute()

    async def get_active_buckets(self) -> set[str]:
        return await self._redis.smembers("geo:active_buckets")

    async def get_bucket_members(self, h3_cell: str) -> set[str]:
        return await self._redis.smembers(f"geo:bucket:{h3_cell}")

    async def get_user_presence(self, user_id: str) -> dict[str, str]:
        return await self._redis.hgetall(f"presence:{user_id}")

    async def batch_get_presences(
        self, user_ids: list[str]
    ) -> dict[str, dict[str, str]]:
        if not user_ids:
            return {}

        pipe = self._redis.pipeline(transaction=False)
        for uid in user_ids:
            pipe.hgetall(f"presence:{uid}")
        results = await pipe.execute()

        return {
            uid: (res if isinstance(res, dict) else {})
            for uid, res in zip(user_ids, results)
        }

    async def remove_user(self, user_id: str) -> None:
        presence_key = f"presence:{user_id}"
        cell = await self._redis.hget(presence_key, "h3_cell")
        pipe = self._redis.pipeline(transaction=True)

        if cell:
            pipe.srem(f"geo:bucket:{cell}", user_id)

        pipe.delete(presence_key)
        await pipe.execute()

        if cell:
            await self._maybe_prune_bucket(cell)

    async def _maybe_prune_bucket(self, h3_cell: str) -> None:
        bucket_key = f"geo:bucket:{h3_cell}"
        size = await self._redis.scard(bucket_key)
        if size == 0:
            pipe = self._redis.pipeline(transaction=False)
            pipe.srem("geo:active_buckets", h3_cell)
            pipe.delete(bucket_key)
            await pipe.execute()
