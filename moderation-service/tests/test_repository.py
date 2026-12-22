from unittest.mock import AsyncMock

import pytest

from clients.redis import pending_ttl, result_ttl
from models.schemas import ItemRequest
from repositories import advertisements, moderation
from services import model, prediction

pytestmark = pytest.mark.anyio


@pytest.mark.parametrize("value", [True, False])
async def test_cached_prediction_skips_db_and_model(mock_pool, mock_cache, model_sleep, value):
    mock_cache.get.return_value = {"is_violation": value, "fingerprint": None}

    assert await prediction.get_prediction(mock_pool, mock_cache, 10) is value

    mock_cache.get.assert_awaited_once_with("item:10")
    mock_pool.acquire.assert_not_called()
    model_sleep.assert_not_called()
    mock_cache.set.assert_not_awaited()


async def test_prediction_miss_loads_item_and_writes_cache(
    mock_pool, mock_cache, item_data, monkeypatch
):
    connection = mock_pool.acquire.return_value.__aenter__.return_value
    item = ItemRequest(**item_data)
    load = AsyncMock(return_value=item)
    connection.fetchval.return_value = False
    predict = AsyncMock(return_value=False)
    monkeypatch.setattr(advertisements, "get_item_for_prediction", load)
    monkeypatch.setattr(model, "predict", predict)

    assert await prediction.get_prediction(mock_pool, mock_cache, 10) is False

    mock_cache.get.assert_awaited_once_with("item:10")
    load.assert_awaited_once_with(connection, 10)
    predict.assert_called_once_with(item)
    mock_cache.set.assert_awaited_once_with(
        "item:10", {"is_violation": False, "fingerprint": None}, result_ttl
    )


async def test_missing_item_is_not_cached(mock_pool, mock_cache, model_sleep):
    assert await prediction.get_prediction(mock_pool, mock_cache, 10) is None

    model_sleep.assert_not_called()
    mock_cache.set.assert_not_awaited()


async def test_task_hit_skips_db(mock_pool, mock_cache):
    mock_cache.get.return_value = {
        "task_id": 12,
        "status": "completed",
        "is_violation": False,
        "error_message": None,
    }

    result = await moderation.get_result(mock_pool, mock_cache, 12)

    assert result.model_dump() == mock_cache.get.return_value
    mock_cache.get.assert_awaited_once_with("task:12")
    mock_pool.acquire.assert_not_called()
    mock_cache.set.assert_not_awaited()


@pytest.mark.parametrize(
    "status, value, error, ttl",
    [
        ("pending", None, None, pending_ttl),
        ("completed", True, None, result_ttl),
        ("failed", None, "model error", result_ttl),
    ],
)
async def test_task_miss_caches_db_response(mock_pool, mock_cache, status, value, error, ttl):
    row = {"task_id": 12, "status": status, "is_violation": value, "error_message": error}
    connection = mock_pool.acquire.return_value.__aenter__.return_value
    connection.fetchrow.return_value = row

    result = await moderation.get_result(mock_pool, mock_cache, 12)

    assert result.model_dump() == row
    mock_cache.get.assert_awaited_once_with("task:12")
    connection.fetchrow.assert_awaited_once()
    assert connection.fetchrow.await_args.args[1] == 12
    mock_cache.set.assert_awaited_once_with("task:12", row, ttl)


async def test_missing_task_is_not_cached(mock_pool, mock_cache):
    assert await moderation.get_result(mock_pool, mock_cache, 12) is None

    mock_cache.set.assert_not_awaited()


async def test_close_invalidates_only_this_item_and_its_tasks(mock_pool, mock_cache):
    connection = mock_pool.acquire.return_value.__aenter__.return_value
    connection.fetchval.return_value = 10
    connection.fetch = AsyncMock(return_value=[{"id": 12}, {"id": 13}])
    connection.execute = AsyncMock()

    assert await advertisements.close_item(connection, mock_cache, 10)

    mock_cache.delete.assert_awaited_once_with("item:10", "input:10", "task:12", "task:13")
