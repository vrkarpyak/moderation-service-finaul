import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiokafka import TopicPartition
from aiokafka.errors import KafkaConnectionError

from settings import moderation_dlq_topic, moderation_topic
from workers import moderation_worker as worker
from workers.outbox_relay import publish_batch


@pytest.fixture
def kafka_mocks():
    return AsyncMock(), AsyncMock()


@pytest.fixture
def sleep_mock(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr(worker.asyncio, "sleep", sleep)
    return sleep


@pytest.mark.integration
@pytest.mark.anyio
async def test_duplicate_event_is_processed_once(
    read_task, cache, db_connection, db_pool, queued_event, kafka_message, kafka_mocks, monkeypatch
):
    producer, consumer = kafka_mocks
    predict = AsyncMock(return_value=True)
    monkeypatch.setattr(worker.model, "predict", predict)

    await worker.process_message(db_pool, producer, consumer, kafka_message, cache)
    await worker.process_message(db_pool, producer, consumer, kafka_message, cache)

    predict.assert_called_once()
    producer.send_and_wait.assert_not_awaited()
    assert consumer.commit.await_count == 2
    consumer.commit.assert_awaited_with({TopicPartition(moderation_topic, 2): 14})
    result = await read_task(queued_event.task_id)
    assert result["status"] == "completed"
    assert result["is_violation"] is True
    assert (
        await db_connection.fetchval(
            "select count(*) from processed_events where event_id = $1", queued_event.event_id
        )
        == 1
    )


@pytest.mark.integration
@pytest.mark.anyio
async def test_temporary_errors_retry_then_succeed(
    read_task, cache, db_pool, queued_event, kafka_message, kafka_mocks, sleep_mock, monkeypatch
):
    producer, consumer = kafka_mocks
    predict = AsyncMock(
        side_effect=[TimeoutError(), worker.TemporaryModerationError("retry"), False]
    )
    monkeypatch.setattr(worker.model, "predict", predict)

    await worker.process_message(db_pool, producer, consumer, kafka_message, cache)

    assert predict.call_count == 3
    assert sleep_mock.await_count == 2
    producer.send_and_wait.assert_not_awaited()
    consumer.commit.assert_awaited_once()
    result = await read_task(queued_event.task_id)
    assert result["status"] == "completed"
    assert result["is_violation"] is False


@pytest.mark.integration
@pytest.mark.anyio
async def test_deleted_item_is_sent_to_dlq_without_retry(
    read_task, cache, db_connection, db_pool, queued_event, kafka_message, kafka_mocks, sleep_mock
):
    producer, consumer = kafka_mocks
    await db_connection.execute("delete from advertisements where id = $1", queued_event.item_id)

    await worker.process_message(db_pool, producer, consumer, kafka_message, cache)

    sleep_mock.assert_not_awaited()
    producer.send_and_wait.assert_awaited_once()
    args = producer.send_and_wait.await_args
    assert args.args == (moderation_dlq_topic,)
    assert args.kwargs["key"] == kafka_message.key
    payload = json.loads(args.kwargs["value"])
    assert json.loads(payload["original"]) == queued_event.model_dump(mode="json")
    assert payload["attempts"] == 1
    assert payload["error_type"] == "PermanentModerationError"
    assert payload["source"] == {"topic": moderation_topic, "partition": 2, "offset": 13}
    result = await read_task(queued_event.task_id)
    assert result["status"] == "failed"
    assert result["error_message"] == payload["error"] == "item not found"
    consumer.commit.assert_awaited_once()


@pytest.mark.integration
@pytest.mark.anyio
async def test_exhausted_retries_wait_for_dlq_and_database_before_committing(
    read_task, cache, db_pool, queued_event, kafka_message, kafka_mocks, sleep_mock, monkeypatch
):
    producer, consumer = kafka_mocks
    predict = AsyncMock(side_effect=worker.TemporaryModerationError("model unavailable"))
    monkeypatch.setattr(worker.model, "predict", predict)

    async def verify_uncommitted(*args, **kwargs):
        result = await read_task(queued_event.task_id)
        assert result["status"] == "pending"
        consumer.commit.assert_not_awaited()
        if producer.send_and_wait.await_count == 1:
            raise KafkaConnectionError("dlq unavailable")

    async def verify_failed(*args, **kwargs):
        result = await read_task(queued_event.task_id)
        assert result["status"] == "failed"
        assert result["error_message"] == "model unavailable"

    producer.send_and_wait.side_effect = verify_uncommitted
    consumer.commit.side_effect = verify_failed

    await worker.process_message(db_pool, producer, consumer, kafka_message, cache)

    assert predict.call_count == 3
    assert sleep_mock.await_count == 3
    assert producer.send_and_wait.await_count == 2
    payload = json.loads(producer.send_and_wait.await_args.kwargs["value"])
    assert payload["attempts"] == 3
    assert payload["error_type"] == "TemporaryModerationError"
    consumer.commit.assert_awaited_once()


@pytest.mark.integration
@pytest.mark.anyio
@pytest.mark.parametrize("value", [b"{", b"\xff", None])
async def test_invalid_message_reaches_dlq(cache, db_pool, kafka_mocks, sleep_mock, value):
    producer, consumer = kafka_mocks
    message = SimpleNamespace(topic=moderation_topic, partition=0, offset=0, key=None, value=value)

    await worker.process_message(db_pool, producer, consumer, message, cache)

    sleep_mock.assert_not_awaited()
    producer.send_and_wait.assert_awaited_once()
    payload = json.loads(producer.send_and_wait.await_args.kwargs["value"])
    assert payload["attempts"] == 1
    assert payload["error_type"] == "PermanentModerationError"
    consumer.commit.assert_awaited_once_with({TopicPartition(moderation_topic, 0): 1})


@pytest.mark.integration
@pytest.mark.anyio
async def test_invalid_message_with_identifiers_marks_task_failed(
    read_task, cache, db_pool, queued_event, kafka_message, kafka_mocks, sleep_mock
):
    producer, consumer = kafka_mocks
    payload = json.loads(kafka_message.value)
    del payload["created_at"]
    kafka_message.value = json.dumps(payload).encode()

    await worker.process_message(db_pool, producer, consumer, kafka_message, cache)

    sleep_mock.assert_not_awaited()
    producer.send_and_wait.assert_awaited_once()
    result = await read_task(queued_event.task_id)
    assert result["status"] == "failed"
    assert "created_at" in result["error_message"]
    consumer.commit.assert_awaited_once()


@pytest.mark.integration
@pytest.mark.anyio
async def test_task_runs_through_relay_and_worker(
    cache, db_client, db_pool, queued_event, kafka_mocks
):
    producer, consumer = kafka_mocks
    assert await publish_batch(db_pool, producer) == 1
    published = producer.send_and_wait.await_args
    message = SimpleNamespace(
        topic=published.args[0],
        partition=0,
        offset=0,
        key=published.kwargs["key"],
        value=published.kwargs["value"],
    )

    await worker.process_message(db_pool, producer, consumer, message, cache)

    response = db_client.get(f"/moderation_result/{queued_event.task_id}")
    assert response.status_code == 200
    assert response.json() == {
        "task_id": queued_event.task_id,
        "status": "completed",
        "is_violation": True,
        "error_message": None,
    }


@pytest.mark.parametrize(
    "attempt, exponential_part", [(0, 0.5), (1, 1), (2, 2), (3, 4), (4, 8), (5, 10), (9, 10)]
)
@pytest.mark.parametrize("fraction", [0.0, 0.4, 1.0])
def test_backoff_delay(attempt, exponential_part, fraction, monkeypatch):
    monkeypatch.setattr(
        worker.random, "uniform", lambda start, end: start + fraction * (end - start)
    )

    assert worker.backoff_delay(attempt) == pytest.approx(
        exponential_part + fraction * worker.backoff_jitter
    )
