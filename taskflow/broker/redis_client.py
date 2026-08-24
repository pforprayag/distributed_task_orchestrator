"""Redis client connection pool management."""

from typing import Optional
import redis.asyncio as aioredis
from taskflow.config import get_settings

settings = get_settings()

_redis_client: Optional[aioredis.Redis] = None


def get_redis_client() -> aioredis.Redis:
    """
    Returns a singleton Redis client instance backed by a connection pool.
    """
    global _redis_client
    if _redis_client is None:
        _redis_client = aioredis.from_url(
            settings.REDIS_URL,
            encoding="utf-8",
            decode_responses=True,
            max_connections=50
        )
    return _redis_client


async def close_redis_client():
    """
    Closes the Redis connection pool cleanly.
    """
    global _redis_client
    if _redis_client is not None:
        await _redis_client.close()
        _redis_client = None


async def ping_redis() -> bool:
    """
    Pings the Redis server to verify connectivity.
    """
    client = get_redis_client()
    try:
        return await client.ping()
    except Exception:
        return False
