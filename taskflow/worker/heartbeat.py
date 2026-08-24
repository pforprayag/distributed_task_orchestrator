"""Worker heartbeat emitter maintaining active lease in Redis."""

import asyncio
from typing import Optional
import redis.asyncio as aioredis
from taskflow.broker.redis_client import get_redis_client
from taskflow.config import get_settings

settings = get_settings()


class WorkerHeartbeat:
    """Emits periodic heartbeat signals to Redis to declare worker node liveness."""

    def __init__(
        self,
        worker_id: str,
        interval_seconds: Optional[float] = None,
        ttl_seconds: Optional[float] = None,
        redis_client: Optional[aioredis.Redis] = None
    ):
        self.worker_id = worker_id
        self.interval_seconds = interval_seconds or settings.WORKER_HEARTBEAT_INTERVAL_SECONDS
        self.ttl_seconds = int(ttl_seconds or settings.SCHEDULER_HEARTBEAT_TIMEOUT_SECONDS)
        self.redis = redis_client or get_redis_client()
        self.heartbeat_key = f"taskflow:worker:{self.worker_id}:heartbeat"
        self._running = False
        self._task: Optional[asyncio.Task] = None

    async def _emit_loop(self):
        """Internal heartbeat emission loop."""
        while self._running:
            try:
                # SET taskflow:worker:<worker_id>:heartbeat "alive" EX <ttl>
                await self.redis.set(
                    self.heartbeat_key,
                    "alive",
                    ex=self.ttl_seconds
                )
            except Exception:
                pass  # Ignore transient network glitches
            await asyncio.sleep(self.interval_seconds)

    def start(self) -> asyncio.Task:
        """Starts the background heartbeat emission task."""
        if not self._running:
            self._running = True
            self._task = asyncio.create_task(self._emit_loop())
        return self._task

    async def stop(self):
        """Stops the heartbeat loop and clears the heartbeat key."""
        self._running = False
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        try:
            await self.redis.delete(self.heartbeat_key)
        except Exception:
            pass
