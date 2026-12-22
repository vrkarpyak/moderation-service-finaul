import json
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from aiokafka import TopicPartition
from aiokafka.errors import KafkaConnectionError
from prometheus_client import REGISTRY

from clients import kafka
from models.schemas import ModerationEvent
from observability.tracing import trace_id
from settings import moderation_dlq_topic, moderation_topic
from workers import moderation_worker as worker

pytestmark = pytest.mark.anyio


@pytest.fixture
def event():
    return ModerationEvent(
        event_id=uuid4(), task_id=5, item_id=21, created_at=datetime.now(timezone.utc)
    )


@pytest.mark.parametrize("succeeds", [True, False])
async def test_temporary_failure_budget(monkeypatch, event, succeeds):
    error = worker.TemporaryModerationError("offline")
    handle = AsyncMock(side_effect=[error, error, None if succeeds else error])
    pause = AsyncMock()
    monkeypatch.setattr(worker, "handle_event", handle)
    monkeypatch.setattr(worker.asyncio, "sleep", pause)
    monkeypatch.setattr(worker.random, "uniform", lambda *_: 0.1)
    before = REGISTRY.get_sample_value("moderation_retries_total")
    result, attempts = await worker.handle_with_retry(AsyncMock(), AsyncMock(), event)
    assert attempts == handle.await_count == 3
    assert result is (None if succeeds else error)
    assert [call.args[0] for call in pause.await_args_list] == [0.6, 1.1]
    assert REGISTRY.get_sample_value("moderation_retries_total") - before == 2


async def test_permanent_error_is_not_retried(monkeypatch, event):
    error = worker.PermanentModerationError("bad event")
    handle = AsyncMock(side_effect=error)
    monkeypatch.setattr(worker, "handle_event", handle)
    assert await worker.handle_with_retry(AsyncMock(), AsyncMock(), event) == (error, 1)
    handle.assert_awaited_once()


@pytest.mark.parametrize("offline", [True, False])
async def test_invalid_payload_committed_only_after_dlq_ack(offline):
    message = SimpleNamespace(
        topic=moderation_topic,
        partition=1,
        key=b"21",
        offset=9,
        value=b"not json",
        headers=[("trace_id", b"delivery-unit")],
    )
    producer, consumer = AsyncMock(), AsyncMock()
    stop = worker.asyncio.Event()
    stop.set()
    before = REGISTRY.get_sample_value("moderation_dlq_total")

    async def publish(topic, **kwargs):
        consumer.commit.assert_not_awaited()
        assert topic == moderation_dlq_topic
        assert kwargs["headers"] == message.headers
        assert json.loads(kwargs["value"])["original"] == "not json"
        if offline:
            raise KafkaConnectionError("offline")

    producer.send_and_wait.side_effect = publish
    call = worker.process_message(AsyncMock(), producer, consumer, message, AsyncMock(), stop)
    if offline:
        with pytest.raises(KafkaConnectionError):
            await call
        consumer.commit.assert_not_awaited()
    else:
        await call
        consumer.commit.assert_awaited_once_with({TopicPartition(moderation_topic, 1): 10})
    assert trace_id.get() == "-"
    assert REGISTRY.get_sample_value("moderation_dlq_total") - before == int(not offline)


async def test_kafka_client_policy(monkeypatch):
    make_consumer = MagicMock()
    make_producer = MagicMock(return_value=AsyncMock())
    monkeypatch.setattr(kafka, "AIOKafkaConsumer", make_consumer)
    monkeypatch.setattr(kafka, "AIOKafkaProducer", make_producer)
    kafka.create_consumer()
    assert make_consumer.call_args.kwargs["enable_auto_commit"] is False
    assert make_consumer.call_args.kwargs["group_id"] == kafka.KAFKA_GROUP
    async with kafka.open_producer() as producer:
        producer.start.assert_awaited_once()
        assert make_producer.call_args.kwargs["acks"] == "all"
    producer.stop.assert_awaited_once()
