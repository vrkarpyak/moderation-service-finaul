import json
from unittest.mock import AsyncMock

import pytest
from aiokafka.errors import KafkaConnectionError

from repositories import outbox
from settings import moderation_topic
from workers.outbox_relay import publish_batch

pytestmark = [pytest.mark.anyio, pytest.mark.integration]


async def test_relay_publishes_only_unpublished(db_connection, db_pool, queued_event, queue_task):
    sent = await queue_task()
    await outbox.mark_published(db_connection, [sent.event_id])
    producer = AsyncMock()

    assert await publish_batch(db_pool, producer) == 1
    assert await publish_batch(db_pool, producer) == 0

    producer.send_and_wait.assert_awaited_once()
    args = producer.send_and_wait.await_args
    assert args.args == (moderation_topic,)
    assert args.kwargs["key"] == str(queued_event.item_id).encode()
    assert json.loads(args.kwargs["value"]) == queued_event.model_dump(mode="json")
    assert await db_connection.fetchval(
        "select published_at from outbox where event_id = $1", queued_event.event_id
    )


async def test_send_failure_leaves_event_for_retry(db_connection, db_pool, queued_event):
    producer = AsyncMock()
    producer.send_and_wait.side_effect = [KafkaConnectionError("offline"), None]

    with pytest.raises(KafkaConnectionError):
        await publish_batch(db_pool, producer)
    assert (
        await db_connection.fetchval(
            "select published_at from outbox where event_id = $1", queued_event.event_id
        )
        is None
    )

    assert await publish_batch(db_pool, producer) == 1
    assert producer.send_and_wait.await_count == 2


async def test_relay_skips_rows_locked_by_another_relay(
    db_connection, db_pool, queued_event, queue_task
):
    available = await queue_task()
    producer = AsyncMock()

    async with db_connection.transaction():
        await db_connection.fetchval(
            "select event_id from outbox where event_id = $1 for update", queued_event.event_id
        )
        assert await publish_batch(db_pool, producer) == 1

    payload = json.loads(producer.send_and_wait.await_args.kwargs["value"])
    assert payload["event_id"] == str(available.event_id)
