"""Redis-backed sliding window rate limiter and FastAPI middleware."""

import time
from typing import Optional, Tuple
from fastapi import HTTPException, Request, Response, status
from starlette.middleware.base import BaseHTTPMiddleware
import redis.asyncio as aioredis

from taskflow.broker.redis_client import get_redis_client


# Lua script for atomic sliding-window rate limiting in Redis
SLIDING_WINDOW_LUA = """
local key = KEYS[1]
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])

-- Remove elements outside the current sliding window
local clear_before = now - window
redis.call('ZREMRANGEBYSCORE', key, '-inf', clear_before)

-- Count current requests in window
local current_requests = redis.call('ZCARD', key)

if current_requests < limit then
    -- Add current request timestamp
    redis.call('ZADD', key, now, now .. '-' .. math.random())
    redis.call('EXPIRE', key, math.ceil(window))
    return {1, limit - current_requests - 1, math.ceil(window)}
else
    return {0, 0, math.ceil(window)}
end
"""


class RateLimiter:
    """Sliding-window rate limiter utilizing Redis sorted sets."""

    def __init__(
        self,
        redis_client: Optional[aioredis.Redis] = None,
        default_limit: int = 100,
        default_window_seconds: int = 60
    ):
        self.redis = redis_client or get_redis_client()
        self.default_limit = default_limit
        self.default_window = default_window_seconds

    async def is_allowed(
        self,
        identifier: str,
        limit: Optional[int] = None,
        window_seconds: Optional[int] = None
    ) -> Tuple[bool, int, int]:
        """
        Evaluates whether a request with the given identifier is permitted.
        Returns: (allowed: bool, remaining_tokens: int, reset_seconds: int)
        """
        key = f"taskflow:ratelimit:{identifier}"
        now = time.time()
        win = window_seconds or self.default_window
        lim = limit or self.default_limit

        try:
            res = await self.redis.eval(
                SLIDING_WINDOW_LUA,
                1,
                key,
                str(now),
                str(win),
                str(lim)
            )
            allowed = bool(res[0])
            remaining = int(res[1])
            reset_seconds = int(res[2])
            return allowed, remaining, reset_seconds
        except Exception:
            # On Redis connectivity glitch, fail open to avoid service outage
            return True, lim, win


class RateLimitMiddleware(BaseHTTPMiddleware):
    """FastAPI middleware applying global client IP rate limiting."""

    def __init__(
        self,
        app,
        rate_limiter: Optional[RateLimiter] = None,
        limit: int = 120,
        window_seconds: int = 60
    ):
        super().__init__(app)
        self.rate_limiter = rate_limiter or RateLimiter(default_limit=limit, default_window_seconds=window_seconds)
        self.limit = limit
        self.window = window_seconds

    async def dispatch(self, request: Request, call_next):
        # Exclude internal health and metrics endpoints
        if request.url.path in ("/healthz", "/metrics", "/docs", "/openapi.json", "/redoc"):
            return await call_next(request)

        client_ip = request.client.host if request.client else "unknown"
        allowed, remaining, reset_seconds = await self.rate_limiter.is_allowed(
            identifier=f"ip:{client_ip}",
            limit=self.limit,
            window_seconds=self.window
        )

        if not allowed:
            return Response(
                content='{"detail": "Rate limit exceeded. Try again later."}',
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                media_type="application/json",
                headers={
                    "X-RateLimit-Limit": str(self.limit),
                    "X-RateLimit-Remaining": "0",
                    "X-RateLimit-Reset": str(reset_seconds),
                    "Retry-After": str(reset_seconds)
                }
            )

        response = await call_next(request)
        response.headers["X-RateLimit-Limit"] = str(self.limit)
        response.headers["X-RateLimit-Remaining"] = str(max(0, remaining))
        response.headers["X-RateLimit-Reset"] = str(reset_seconds)
        return response
