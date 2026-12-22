import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiokafka import TopicPartition
from aiokafka.errors import KafkaConnectionError

from settings import moderation_topic
from workers import moderation_worker as worker


@pytest.mark.integration
@pytest.mark.anyio
async def test_worker_commits_current_message_before_closing(
    read_task, db_pool, queued_event, monkeypatch
):
    stop_requested = asyncio.Event()
    order = []
    partition = TopicPartition(moderation_topic, 0)
    message = SimpleNamespace(
        topic=moderation_topic,
        partition=0,
        offset=0,
        key=str(queued_event.item_id).encode(),
        value=queued_event.model_dump_json().encode(),
    )

    @asynccontextmanager
    async def open_pool():
        yield db_pool
        order.append("pool closed")

    @asynccontextmanager
    async def open_producer():
        yield AsyncMock()
        order.append("producer closed")

    async def commit(offsets):
        assert stop_requested.is_set()
        assert offsets == {partition: 1}
        result = await read_task(queued_event.task_id)
        assert result["status"] == "completed"
        order.append("offset committed")

    async def stop():
        order.append("consumer closed")

    async def request_stop_during_prediction(item):
        stop_requested.set()
        await asyncio.sleep(0)
        return True

    consumer = AsyncMock()
    consumer.getmany.return_value = {partition: [message]}
    consumer.commit.side_effect = commit
    consumer.stop.side_effect = stop
    monkeypatch.setattr(worker, "create_database_pool", open_pool)
    monkeypatch.setattr(worker, "open_producer", open_producer)
    monkeypatch.setattr(worker, "create_consumer", lambda: consumer)
    monkeypatch.setattr(worker.model, "predict", request_stop_during_prediction)

    await worker.run_worker(stop_requested)

    consumer.getmany.assert_awaited_once()
    assert order == ["offset committed", "consumer closed", "producer closed", "pool closed"]


@pytest.mark.integration
@pytest.mark.anyio
async def test_shutdown_leaves_offset_uncommitted_if_dlq_is_unavailable(
    read_task, cache, db_connection, db_pool, queued_event
):
    stop_requested = asyncio.Event()
    await db_connection.execute("delete from advertisements where id = $1", queued_event.item_id)
    message = SimpleNamespace(
        topic=moderation_topic,
        partition=0,
        offset=0,
        key=str(queued_event.item_id).encode(),
        value=queued_event.model_dump_json().encode(),
    )
    producer = AsyncMock()
    consumer = AsyncMock()

    async def unavailable(*args, **kwargs):
        stop_requested.set()
        raise KafkaConnectionError("offline")

    producer.send_and_wait.side_effect = unavailable

    with pytest.raises(KafkaConnectionError):
        await worker.process_message(db_pool, producer, consumer, message, cache, stop_requested)

    consumer.commit.assert_not_awaited()
    result = await read_task(queued_event.task_id)
    assert result["status"] == "pending"
