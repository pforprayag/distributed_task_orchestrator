"""Redis-backed distributed leader election using atomic locks and keep-alive leases."""

import asyncio
import uuid
from typing import Optional
import redis.asyncio as aioredis
from taskflow.broker.redis_client import get_redis_client
from taskflow.config import get_settings

settings = get_settings()

# Lua script to safely release lock only if the token matches
RELEASE_LOCK_LUA = """
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
"""

# Lua script to safely extend lock lease only if token matches
EXTEND_LOCK_LUA = """
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("expire", KEYS[1], ARGV[2])
else
    return 0
end
"""


class LeaderElection:
    """Provides high-availability distributed single-leader election for scheduler nodes."""

    def __init__(
        self,
        lock_name: str = "taskflow:scheduler:leader_lock",
        ttl_seconds: Optional[float] = None,
        redis_client: Optional[aioredis.Redis] = None
    ):
        self.lock_name = lock_name
        self.ttl_seconds = int(ttl_seconds or settings.SCHEDULER_LEADER_LOCK_TTL_SECONDS)
        self.redis = redis_client or get_redis_client()
        self.token = str(uuid.uuid4())
        self.is_leader = False
        self._keepalive_task: Optional[asyncio.Task] = None
        self._running = False

    async def try_acquire(self) -> bool:
        """
        Attempts to acquire the leader lock via SET NX EX.
        Returns True if leadership acquired, False otherwise.
        """
        acquired = await self.redis.set(
            self.lock_name,
            self.token,
            nx=True,
            ex=self.ttl_seconds
        )
        self.is_leader = bool(acquired)
        if self.is_leader and (not self._keepalive_task or self._keepalive_task.done()):
            self._start_keepalive()
        return self.is_leader

    def _start_keepalive(self):
        """Spawns background lease renewal loop."""
        self._running = True
        self._keepalive_task = asyncio.create_task(self._keepalive_loop())

    async def _keepalive_loop(self):
        """Periodically renews leader lock lease while holding leadership."""
        renew_interval = max(1.0, self.ttl_seconds / 3.0)
        try:
            while self._running and self.is_leader:
                await asyncio.sleep(renew_interval)
                res = await self.redis.eval(
                    EXTEND_LOCK_LUA,
                    1,
                    self.lock_name,
                    self.token,
                    self.ttl_seconds
                )
                if res != 1:
                    # Lost leadership
                    self.is_leader = False
                    break
        except asyncio.CancelledError:
            pass
        except Exception:
            self.is_leader = False

    async def release(self):
        """Releases the leader lock safely using Lua token check."""
        self._running = False
        if self._keepalive_task and not self._keepalive_task.done():
            self._keepalive_task.cancel()
            try:
                await self._keepalive_task
            except asyncio.CancelledError:
                pass

        if self.is_leader:
            try:
                await self.redis.eval(
                    RELEASE_LOCK_LUA,
                    1,
                    self.lock_name,
                    self.token
                )
            except Exception:
                pass
            finally:
                self.is_leader = False
