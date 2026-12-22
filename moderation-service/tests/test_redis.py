import asyncio
import json
from unittest.mock import AsyncMock, Mock

import pytest

from clients.redis import pending_ttl, result_ttl
from repositories import moderation
from workers import moderation_worker


@pytest.mark.integration
@pytest.mark.anyio
async def test_redis_read_write_replace_delete(cache):
    key = "task:12"
    assert await cache.get(key) is None
    await cache.set(key, {"is_violation": False})
    assert await cache.get(key) == {"is_violation": False}
    assert 0 < await cache.client.ttl(cache.key(key)) <= result_ttl

    await cache.set(key, {"is_violation": True})
    assert await cache.get(key) == {"is_violation": True}
    await cache.delete(key)
    await cache.delete(key)
    assert await cache.get(key) is None


@pytest.mark.integration
@pytest.mark.anyio
async def test_redis_expires_keys(cache):
    await cache.set("item:12", {"is_violation": False}, ttl=1)
    assert await cache.get("item:12") is not None
    await asyncio.sleep(1.05)
    assert await cache.get("item:12") is None


@pytest.mark.integration
@pytest.mark.anyio
async def test_simple_prediction_skips_model_on_second_request(
    db_client, db_item, cache, model_sleep
):
    item_id = db_item["id"]
    for _ in range(2):
        response = db_client.get("/simple_predict", params={"item_id": item_id})
        assert response.status_code == 200
        assert response.json() is True
    model_sleep.assert_called_once()
    assert (await cache.get(f"item:{item_id}"))["is_violation"] is True


@pytest.mark.integration
@pytest.mark.anyio
async def test_request_changes_refresh_only_full_prediction(
    db_client, db_item, item_data, model_sleep
):
    item_data["item_id"] = db_item["id"]
    item_data["seller_id"] = db_item["seller_id"]
    for _ in range(2):
        assert db_client.post("/predict", json=item_data).json() is False
    model_sleep.assert_called_once()

    assert db_client.get("/simple_predict", params={"item_id": db_item["id"]}).json() is True
    item_data["images_qty"] = 0
    assert db_client.post("/predict", json=item_data).json() is True
    assert model_sleep.call_count == 3


@pytest.mark.integration
@pytest.mark.anyio
@pytest.mark.parametrize("status", ["completed", "failed"])
async def test_worker_invalidates_pending_immediately(
    status, db_pool, db_client, queued_event, cache, kafka_message, monkeypatch
):
    key = f"task:{queued_event.task_id}"
    url = f"/moderation_result/{queued_event.task_id}"
    assert db_client.get(url).json()["status"] == "pending"
    assert (await cache.get(key))["status"] == "pending"
    assert 0 < await cache.client.ttl(cache.key(key)) <= pending_ttl

    if status == "failed":
        error = moderation_worker.PermanentModerationError("invalid input")
        monkeypatch.setattr(moderation_worker.model, "predict", Mock(side_effect=error))
    await moderation_worker.process_message(db_pool, AsyncMock(), AsyncMock(), kafka_message, cache)

    assert await cache.get(key) is None
    result = db_client.get(url).json()
    assert result["status"] == status
    assert result == json.loads(await cache.client.get(cache.key(key)))
    assert pending_ttl < await cache.client.ttl(cache.key(key)) <= result_ttl


@pytest.mark.integration
@pytest.mark.anyio
async def test_locked_task_returns_committed_status_without_caching(
    db_connection, db_pool, cache, queued_event
):
    async with db_connection.transaction():
        await moderation.lock_task(db_connection, queued_event.task_id)
        await moderation.complete_task(db_connection, cache, queued_event.task_id, False)
        result = await asyncio.wait_for(
            moderation.get_result(db_pool, cache, queued_event.task_id), timeout=2
        )
        assert result.status == "pending"
        assert await cache.get(f"task:{queued_event.task_id}") is None
    result = await moderation.get_result(db_pool, cache, queued_event.task_id)
    assert result.status == "completed"
    assert result.is_violation is False
