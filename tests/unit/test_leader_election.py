"""Unit tests for Redlock distributed leader election."""

import pytest
from unittest.mock import AsyncMock
from taskflow.scheduler.leader_election import LeaderElection


@pytest.mark.asyncio
async def test_leader_election_acquire_success():
    mock_redis = AsyncMock()
    mock_redis.set.return_value = True

    leader = LeaderElection(lock_name="test:lock", ttl_seconds=5, redis_client=mock_redis)
    acquired = await leader.try_acquire()

    assert acquired is True
    assert leader.is_leader is True
    mock_redis.set.assert_called_once_with("test:lock", leader.token, nx=True, ex=5)

    await leader.release()
    assert leader.is_leader is False


@pytest.mark.asyncio
async def test_leader_election_acquire_failed():
    mock_redis = AsyncMock()
    mock_redis.set.return_value = None  # Lock already held by another node

    leader = LeaderElection(lock_name="test:lock", ttl_seconds=5, redis_client=mock_redis)
    acquired = await leader.try_acquire()

    assert acquired is False
    assert leader.is_leader is False


@pytest.mark.asyncio
async def test_leader_election_release_lua():
    mock_redis = AsyncMock()
    mock_redis.set.return_value = True
    mock_redis.eval.return_value = 1

    leader = LeaderElection(lock_name="test:lock", ttl_seconds=5, redis_client=mock_redis)
    await leader.try_acquire()
    assert leader.is_leader is True

    await leader.release()
    assert leader.is_leader is False
    mock_redis.eval.assert_called_once()
