from __future__ import annotations

import time

from fastapi import HTTPException

from app import state

TOKEN_BUCKET_LUA = """
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])

local bucket = redis.call("HMGET", key, "tokens", "last_update")
local tokens = tonumber(bucket[1])
local last_update = tonumber(bucket[2])

if not tokens then
    tokens = capacity
    last_update = now
else
    local time_passed = math.max(0, now - last_update)
    local new_tokens = time_passed * refill_rate
    tokens = math.min(capacity, tokens + new_tokens)
end

if tokens >= cost then
    tokens = tokens - cost
    redis.call("HMSET", key, "tokens", tokens, "last_update", now)
    redis.call("EXPIRE", key, math.ceil(capacity / refill_rate))
    return {1, tokens}
else
    redis.call("HMSET", key, "tokens", tokens, "last_update", last_update)
    return {0, tokens}
end
"""


class DistributedRateLimiter:
    def __init__(self):
        self.sha = None

    async def _load_script(self):
        if not self.sha:
            self.sha = await state.redis_client.script_load(TOKEN_BUCKET_LUA)

    async def enforce(
        self, key: str, capacity: int, refill_rate: float, cost: int = 1
    ):
        await self._load_script()
        now = int(time.time())

        try:
            result = await state.redis_client.evalsha(
                self.sha, 1, key, capacity, refill_rate, now, cost
            )
            allowed, remaining = result

            if not allowed:
                raise HTTPException(
                    status_code=429, detail="Rate limit exceeded — try again later."
                )
            return remaining

        except HTTPException:
            raise
        except Exception as e:
            if "NOSCRIPT" in str(e):
                self.sha = None
                await self._load_script()
                return await self.enforce(key, capacity, refill_rate, cost)
            raise


limiter = DistributedRateLimiter()
