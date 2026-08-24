"""Unit tests for Redis Broker (Producer, Consumer, PubSub, Heartbeat)."""

import json
import pytest
from unittest.mock import AsyncMock
from taskflow.broker.redis_pubsub import EventBroadcaster
from taskflow.broker.stream_consumer import TaskStreamConsumer
from taskflow.broker.stream_producer import TaskStreamProducer
from taskflow.worker.heartbeat import WorkerHeartbeat


@pytest.mark.asyncio
async def test_task_stream_producer():
    mock_redis = AsyncMock()
    mock_redis.xadd.return_value = "1000-0"

    producer = TaskStreamProducer(redis_client=mock_redis)
    msg_id = await producer.publish_task(
        task_instance_id="11111111-1111-1111-1111-111111111111",
        dag_run_id="22222222-2222-2222-2222-222222222222",
        dag_id="sample_dag",
        task_id="extract",
        operator_type="PythonOperator",
        try_number=0,
        max_retries=3,
        timeout_seconds=300,
        input_payload={"param": 1}
    )

    assert msg_id == "1000-0"
    mock_redis.xadd.assert_called_once()
    args, kwargs = mock_redis.xadd.call_args
    assert args[0] == "taskflow:stream:tasks"
    assert args[1]["task_id"] == "extract"
    assert args[1]["try_number"] == "0"


@pytest.mark.asyncio
async def test_task_stream_producer_dlq():
    mock_redis = AsyncMock()
    mock_redis.xadd.return_value = "1001-0"

    producer = TaskStreamProducer(redis_client=mock_redis)
    msg_id = await producer.publish_to_dlq(
        task_instance_id="11111111-1111-1111-1111-111111111111",
        dag_run_id="22222222-2222-2222-2222-222222222222",
        dag_id="sample_dag",
        task_id="extract",
        operator_type="PythonOperator",
        try_number=3,
        error_message="Fatal error",
        input_payload={}
    )
    assert msg_id == "1001-0"
    assert mock_redis.xadd.call_args[0][0] == "taskflow:stream:dlq"


@pytest.mark.asyncio
async def test_task_stream_consumer_read_and_ack():
    mock_redis = AsyncMock()
    # Mock xreadgroup output: [(stream_name, [(msg_id, raw_fields)])]
    mock_redis.xreadgroup.return_value = [
        (
            "taskflow:stream:tasks",
            [
                (
                    "1000-0",
                    {
                        "task_instance_id": "11111111-1111-1111-1111-111111111111",
                        "dag_run_id": "22222222-2222-2222-2222-222222222222",
                        "dag_id": "sample_dag",
                        "task_id": "extract",
                        "operator_type": "PythonOperator",
                        "try_number": "0",
                        "max_retries": "3",
                        "timeout_seconds": "300",
                        "input_payload": '{"key": "val"}'
                    }
                )
            ]
        )
    ]
    mock_redis.xack.return_value = 1
    mock_redis.xdel.return_value = 1

    consumer = TaskStreamConsumer(worker_id="worker-test", redis_client=mock_redis)
    messages = await consumer.read_tasks(count=1, block_ms=100)

    assert len(messages) == 1
    msg_id, task_data = messages[0]
    assert msg_id == "1000-0"
    assert task_data["task_id"] == "extract"
    assert task_data["input_payload"] == {"key": "val"}

    ack_res = await consumer.ack_task("1000-0")
    assert ack_res == 1
    del_res = await consumer.delete_task("1000-0")
    assert del_res == 1


@pytest.mark.asyncio
async def test_event_broadcaster():
    mock_redis = AsyncMock()
    broadcaster = EventBroadcaster(redis_client=mock_redis)

    await broadcaster.publish_task_state(
        run_id="run-123",
        task_instance_id="ti-456",
        task_id="task-789",
        status="RUNNING"
    )
    mock_redis.publish.assert_called_once()
    channel, payload_str = mock_redis.publish.call_args[0]
    assert channel == "taskflow:events:run:run-123"
    data = json.loads(payload_str)
    assert data["type"] == "TASK_STATE_CHANGE"
    assert data["status"] == "RUNNING"


@pytest.mark.asyncio
async def test_worker_heartbeat_emission_and_stop():
    mock_redis = AsyncMock()
    heartbeat = WorkerHeartbeat(
        worker_id="worker-unit-test",
        interval_seconds=0.01,
        ttl_seconds=10,
        redis_client=mock_redis
    )

    task = heartbeat.start()
    assert task is not None
    await heartbeat.stop()
    assert heartbeat._running is False
    mock_redis.delete.assert_called_once_with("taskflow:worker:worker-unit-test:heartbeat")
