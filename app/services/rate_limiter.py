import os
import time
import uuid
import redis.asyncio as redis
from redis.commands.core import AsyncScript
from dotenv import load_dotenv

load_dotenv()

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
redis_client: redis.Redis | None = None
sliding_window_script: AsyncScript | None = None

SLIDING_WINDOW_LUA = """
local key = KEYS[1]
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

local window_start = now - window
redis.call('ZREMRANGEBYSCORE', key, 0, window_start)

local current_count = redis.call('ZCARD', key)
if current_count >= limit then
    return 0
end

redis.call('ZADD', key, now, member)
redis.call('PEXPIRE', key, window)
return 1
"""


async def init_redis() -> None:
    global redis_client, sliding_window_script
    redis_client = redis.from_url(REDIS_URL, decode_responses=True)
    sliding_window_script = redis_client.register_script(SLIDING_WINDOW_LUA)


async def close_redis() -> None:
    global redis_client, sliding_window_script
    if redis_client:
        await redis_client.aclose()
    redis_client = None
    sliding_window_script = None


async def is_rate_limited(
    account_id: str,
    max_requests: int = 100,
    window_seconds: int = 60,
) -> bool:
    if sliding_window_script is None:
        raise RuntimeError("Redis client is not initialized")

    key = f"rate_limit:transfer:{account_id}"
    now_ms = int(time.time() * 1000)
    window_ms = window_seconds * 1000
    member = f"{now_ms}-{uuid.uuid4()}"

    allowed = await sliding_window_script(
        keys=[key],
        args=[now_ms, window_ms, max_requests, member],
    )
    return allowed == 0
