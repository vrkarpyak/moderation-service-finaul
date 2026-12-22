import asyncio
from unittest.mock import AsyncMock

import pytest
from redis.exceptions import ConnectionError

from repositories import advertisements, moderation
from workers import moderation_worker


@pytest.mark.parametrize(
    "body",
    [
        None,
        {},
        {"item_id": None},
        {"item_id": "1"},
        {"item_id": False},
        {"item_id": 1.5},
        {"item_id": 0},
        {"item_id": -1},
        {"item_id": 2**63},
        {"item_id": 1, "extra": 0},
    ],
)
def test_invalid_close_request(client, body, mock_pool):
    assert client.post("/close", json=body).status_code == 400
    mock_pool.acquire.assert_not_called()


@pytest.mark.integration
@pytest.mark.anyio
async def test_close_clears_all_results_and_blocks_new_predictions(
    db_client, db_connection, db_item, item_data, queue_task, cache
):
    item_id = db_item["id"]
    item_data.update(item_id=item_id, seller_id=db_item["seller_id"])
    body = {"item_id": item_id}
    pending = await queue_task()
    completed = await queue_task()
    failed = await queue_task()
    await moderation.complete_task(db_connection, cache, completed.task_id, False)
    await moderation.fail_task(db_connection, cache, failed, "invalid item")

    assert db_client.get("/simple_predict", params=body).status_code == 200
    assert db_client.post("/predict", json=item_data).status_code == 200
    task_ids = [pending.task_id, completed.task_id, failed.task_id]
    for task_id in task_ids:
        assert db_client.get(f"/moderation_result/{task_id}").status_code == 200
    keys = [f"item:{item_id}", f"input:{item_id}", *[f"task:{t}" for t in task_ids]]
    for key in keys:
        assert await cache.get(key) is not None

    for _ in range(2):
        response = db_client.post("/close", json=body)
        assert response.status_code == 204
        assert response.content == b""

    assert await advertisements.is_closed(db_connection, item_id)
    assert (
        await db_connection.fetchval(
            "select count(*) from moderation_results where item_id = $1", item_id
        )
        == 0
    )
    assert (
        await db_connection.fetchval(
            "select count(*) from outbox where key = $1 and published_at is null", str(item_id)
        )
        == 0
    )
    for key in keys:
        assert await cache.get(key) is None
    for task_id in task_ids:
        assert db_client.get(f"/moderation_result/{task_id}").status_code == 404
    assert db_client.get("/simple_predict", params=body).status_code == 404
    assert db_client.post("/predict", json=item_data).status_code == 404
    assert db_client.post("/async_predict", json=body).status_code == 404


@pytest.mark.integration
@pytest.mark.anyio
async def test_close_only_affects_requested_item(
    db_connection, db_client, db_user, queued_event, cache
):
    other_item = await advertisements.create_item(
        db_connection,
        seller_id=db_user["id"],
        name="книга",
        description="новая книга",
        category=1,
        images_qty=2,
    )
    try:
        url = f"/moderation_result/{queued_event.task_id}"
        assert db_client.get(url).json()["status"] == "pending"
        assert db_client.post("/close", json={"item_id": other_item}).status_code == 204
        assert await cache.get(f"task:{queued_event.task_id}") is not None
        assert db_client.get(url).json()["status"] == "pending"
        assert not await advertisements.is_closed(db_connection, queued_event.item_id)
    finally:
        await db_connection.execute("delete from advertisements where id = $1", other_item)


@pytest.mark.integration
@pytest.mark.anyio
async def test_close_missing_item(db_client, db_connection, db_item):
    await db_connection.execute("delete from advertisements where id = $1", db_item["id"])
    assert db_client.post("/close", json={"item_id": db_item["id"]}).status_code == 404


@pytest.mark.integration
@pytest.mark.anyio
async def test_event_in_transit_cannot_restore_closed_task(
    db_client, queued_event, db_pool, kafka_message, cache, model_sleep, read_task
):
    producer, consumer = AsyncMock(), AsyncMock()
    assert db_client.post("/close", json={"item_id": queued_event.item_id}).status_code == 204

    await moderation_worker.process_message(db_pool, producer, consumer, kafka_message, cache)

    model_sleep.assert_not_called()
    producer.send_and_wait.assert_not_awaited()
    consumer.commit.assert_awaited_once()
    assert await read_task(queued_event.task_id) is None
    assert await cache.get(f"task:{queued_event.task_id}") is None


@pytest.mark.integration
@pytest.mark.anyio
async def test_close_survives_failed_invalidation(
    db_client, db_connection, queued_event, read_task, monkeypatch
):
    cache = db_client.app.state.cache
    url = f"/moderation_result/{queued_event.task_id}"
    assert db_client.get(url).status_code == 200
    delete = cache.delete
    monkeypatch.setattr(cache, "delete", AsyncMock(side_effect=ConnectionError("offline")))
    response = db_client.post("/close", json={"item_id": queued_event.item_id})

    assert response.status_code == 204
    assert await advertisements.is_closed(db_connection, queued_event.item_id)
    assert await read_task(queued_event.task_id) is None
    monkeypatch.setattr(cache, "delete", delete)
    assert db_client.get(url).status_code == 404
    assert not await db_connection.fetchval(
        "select exists(select 1 from outbox where event_id = $1)", queued_event.event_id
    )


@pytest.mark.integration
@pytest.mark.anyio
async def test_close_waits_for_inflight_cache_fill(db_connection, db_pool, db_item, cache):
    item_id = db_item["id"]

    async def close():
        async with db_pool.acquire() as connection:
            return await advertisements.close_item(connection, cache, item_id)

    async with db_connection.transaction():
        await advertisements.get_item_for_prediction(db_connection, item_id)
        closing = asyncio.create_task(close())
        done, _ = await asyncio.wait([closing], timeout=0.1)
        assert not done
        await cache.set(f"item:{item_id}", {"is_violation": True, "fingerprint": None})
    assert await asyncio.wait_for(closing, timeout=2)
    assert await cache.get(f"item:{item_id}") is None
