"""Unit tests for Redis RateLimiter and RateLimitMiddleware."""

import pytest
from unittest.mock import AsyncMock
from fastapi import FastAPI, Request
from httpx import ASGITransport, AsyncClient

from taskflow.core.rate_limiter import RateLimiter, RateLimitMiddleware


@pytest.mark.asyncio
async def test_rate_limiter_allowed_and_blocked():
    mock_redis = AsyncMock()
    # 1. Allowed response: [1, 9, 60]
    mock_redis.eval.return_value = [1, 9, 60]

    limiter = RateLimiter(redis_client=mock_redis, default_limit=10, default_window_seconds=60)
    allowed, remaining, reset = await limiter.is_allowed("test-client")
    assert allowed is True
    assert remaining == 9
    assert reset == 60

    # 2. Blocked response: [0, 0, 60]
    mock_redis.eval.return_value = [0, 0, 60]
    allowed, remaining, reset = await limiter.is_allowed("test-client")
    assert allowed is False
    assert remaining == 0


@pytest.mark.asyncio
async def test_rate_limit_middleware():
    test_app = FastAPI()
    mock_limiter = AsyncMock(spec=RateLimiter)
    mock_limiter.is_allowed.return_value = (True, 95, 60)

    test_app.add_middleware(
        RateLimitMiddleware,
        rate_limiter=mock_limiter,
        limit=100,
        window_seconds=60
    )

    @test_app.get("/api/test")
    async def sample_route():
        return {"hello": "world"}

    transport = ASGITransport(app=test_app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        # 1. Allowed request
        res = await client.get("/api/test")
        assert res.status_code == 200
        assert res.headers["X-RateLimit-Limit"] == "100"
        assert res.headers["X-RateLimit-Remaining"] == "95"

        # 2. Blocked request
        mock_limiter.is_allowed.return_value = (False, 0, 45)
        res_blocked = await client.get("/api/test")
        assert res_blocked.status_code == 429
        assert res_blocked.headers["X-RateLimit-Remaining"] == "0"
        assert res_blocked.headers["Retry-After"] == "45"
