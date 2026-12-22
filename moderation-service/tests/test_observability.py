import asyncio
import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

import settings
from models.schemas import ItemRequest
from observability.tracing import JsonFormatter, trace_id
from services import model, prediction
from services.inference import run_model
from workers import moderation_worker as worker
from workers.outbox_relay import publish_batch, update_metrics


def sample(metric, **labels):
    return REGISTRY.get_sample_value(metric, labels) or 0


def requests(path, status):
    return sample("http_requests_total", method="GET", path=path, status=str(status))


@pytest.fixture
def available_item(mock_pool, item_data):
    connection = mock_pool.acquire.return_value.__aenter__.return_value
    connection.fetchval.return_value = False
    connection.fetchrow.return_value = item_data
    return connection


def test_http_labels_and_histogram(client):
    path = "/moderation_result/{task_id}"
    count = requests(path, 404)
    latency = sample("http_request_duration_seconds_count", method="GET", path=path)
    unmatched = requests("unmatched", 404)
    for task in (1, 2):
        assert client.get(f"/moderation_result/{task}").status_code == 404
    assert client.get("/absent/17").status_code == 404
    assert requests(path, 404) - count == 2
    assert requests("unmatched", 404) - unmatched == 1
    assert sample("http_request_duration_seconds_count", method="GET", path=path) - latency == 2
    exposition = client.get("/metrics").text
    assert 'path="/moderation_result/1"' not in exposition
    for label in ("trace_id", "item_id", "task_id", "seller_id"):
        assert f'{label}="' not in exposition


def test_500_and_in_flight(client, monkeypatch):
    before = requests("/simple_predict", 500)
    active = sample("http_in_flight_requests")
    seen = []

    async def crash(*args, **kwargs):
        seen.append(sample("http_in_flight_requests"))
        raise RuntimeError("internal detail")

    monkeypatch.setattr(prediction, "get_prediction", crash)
    response = client.get("/simple_predict?item_id=1", headers={"X-Request-ID": "error-123"})
    assert response.status_code == 500
    assert "internal detail" not in response.text
    assert response.headers["X-Request-ID"] == "error-123"
    assert seen == [active + 1]
    assert sample("http_in_flight_requests") == active
    assert requests("/simple_predict", 500) - before == 1


@pytest.mark.parametrize("endpoint", ["/simple_predict", "/predict"])
def test_model_timeout(client, available_item, item_data, monkeypatch, endpoint):
    monkeypatch.setattr(model, "sleep", asyncio.sleep)
    monkeypatch.setattr(settings, "MODEL_DELAY_MIN_S", 0.05)
    monkeypatch.setattr(settings, "MODEL_DELAY_MAX_S", 0.05)
    monkeypatch.setattr(settings, "MODEL_TIMEOUT_S", 0.005)
    before = sample("model_predictions_total", result="timeout")
    active = sample("model_in_flight")
    count = sample("model_prediction_duration_seconds_count")
    if endpoint == "/predict":
        response = client.post(endpoint, json=item_data)
    else:
        response = client.get(endpoint, params={"item_id": 10})
    assert response.status_code == 503
    assert "/async_predict" in response.json()["detail"]
    assert sample("model_predictions_total", result="timeout") - before == 1
    assert sample("model_in_flight") == active
    assert sample("model_prediction_duration_seconds_count") - count == 1


def test_model_failure(client, available_item, monkeypatch):
    monkeypatch.setattr(settings, "MODEL_FAILURE_RATE", 1)
    errors = sample("model_predictions_total", result="error")
    assert client.get("/simple_predict?item_id=10").status_code == 503
    assert sample("model_predictions_total", result="error") - errors == 1


@pytest.mark.parametrize("method", ["get", "set"])
def test_redis_degradation(client, available_item, mock_cache, method):
    getattr(mock_cache, method).side_effect = ConnectionError("offline")
    errors = sample("cache_requests_total", result="error")
    response = client.get("/simple_predict?item_id=10")
    assert response.status_code == 200 and response.json() is False
    assert sample("cache_requests_total", result="error") - errors == 1
    available_item.fetchrow.assert_awaited_once()


@pytest.mark.parametrize("label,value", [("ok", False), ("violation", True)])
def test_cache_miss_then_hit(client, available_item, mock_cache, item_data, label, value):
    item_data["images_qty"] = 0 if value else 1
    before = sample("model_predictions_total", result=label)
    hits = sample("cache_requests_total", result="hit")
    misses = sample("cache_requests_total", result="miss")
    assert client.get("/simple_predict?item_id=10").json() is value
    mock_cache.get.return_value = mock_cache.set.await_args.args[1]
    assert client.get("/simple_predict?item_id=10").json() is value
    assert sample("model_predictions_total", result=label) - before == 1
    assert sample("cache_requests_total", result="hit") - hits == 1
    assert sample("cache_requests_total", result="miss") - misses == 1


def test_pool_acquire_timeout(client, mock_pool, mock_cache, model_sleep):
    mock_pool.acquire.return_value.__aenter__.side_effect = TimeoutError()
    assert client.get("/simple_predict?item_id=10").status_code == 503
    mock_pool.acquire.assert_called_once_with(timeout=settings.DB_ACQUIRE_TIMEOUT_S)
    model_sleep.assert_not_awaited()


@pytest.mark.parametrize(
    "failed,code,status",
    [(None, 200, "ok"), ("postgres", 503, "unavailable"), ("redis", 200, "degraded")],
)
def test_health_and_metrics_excluded(client, mock_pool, mock_cache, failed, code, status):
    connection = mock_pool.acquire.return_value.__aenter__.return_value
    connection.fetchval.return_value = 1
    mock_cache.ping.return_value = True
    if failed == "postgres":
        connection.fetchval.side_effect = TimeoutError()
    elif failed == "redis":
        mock_cache.ping.side_effect = ConnectionError("offline")

    paths = ("/health/live", "/health/ready", "/metrics")
    counts = [requests(path, s) for path in paths for s in (200, 503)]
    assert client.get("/health/live").status_code == 200
    mock_pool.acquire.assert_not_called()
    mock_cache.ping.assert_not_awaited()
    ready = client.get("/health/ready")
    assert ready.status_code == code
    assert ready.json()["status"] == status
    assert ready.json().get("dependency") == failed
    connection.fetchval.assert_awaited_once_with("select 1", timeout=0.5)
    assert "http_in_flight_requests" in client.get("/metrics").text
    assert [requests(path, s) for path in paths for s in (200, 503)] == counts


def test_shared_bulkhead_does_not_limit_cache_hits(
    client, available_item, mock_cache, item_data, model_sleep, monkeypatch
):
    monkeypatch.setattr(settings, "MODEL_QUEUE_TIMEOUT_S", 0.003)
    slots = asyncio.Semaphore(0)
    client.app.state.model_slots = slots
    rejected = sample("model_rejected_total")
    for response in (
        client.post("/predict", json=item_data),
        client.get("/simple_predict?item_id=10"),
    ):
        assert response.status_code == 503
        assert response.headers["retry-after"] == "1"
    mock_cache.get.return_value = {"is_violation": False, "fingerprint": None}
    assert client.get("/simple_predict?item_id=10").status_code == 200
    model_sleep.assert_not_awaited()
    assert sample("model_rejected_total") - rejected == 2
    slots.release()
    mock_cache.get.return_value = None
    assert client.get("/simple_predict?item_id=10").status_code == 200
    assert not slots.locked()


def test_trace_id_is_generated_and_reset(client):
    req1 = client.get("/", headers={"X-Request-ID": "test-123"})
    req2 = client.get("/")
    req3 = client.get("/")
    assert req1.headers["X-Request-ID"] == "test-123"
    assert UUID(req2.headers["X-Request-ID"]) != UUID(req3.headers["X-Request-ID"])
    assert trace_id.get() == "-"


@pytest.mark.integration
@pytest.mark.anyio
async def test_trace_chain(
    db_client, db_item, db_connection, db_pool, cache, caplog, capture_trace
):
    caplog.set_level(logging.INFO)
    response = db_client.post(
        "/async_predict", json={"item_id": db_item["id"]}, headers={"X-Request-ID": "test-chain"}
    )
    task = response.json()["task_id"]
    row = await db_connection.fetchrow(
        "select event_id, trace_id from outbox where payload ->> 'task_id' = $1", str(task)
    )
    try:
        assert response.headers["X-Request-ID"] == row["trace_id"] == "test-chain"
        await update_metrics(db_pool)
        backlog = sample("outbox_unpublished")
        producer = AsyncMock()
        assert await publish_batch(db_pool, producer) == 1
        await update_metrics(db_pool)
        assert sample("outbox_unpublished") - backlog == -1
        sent = producer.send_and_wait.await_args
        assert sent.kwargs["headers"] == [("trace_id", b"test-chain")]
        message = SimpleNamespace(topic=sent.args[0], partition=0, offset=0, **sent.kwargs)
        before = sample("moderation_task_e2e_seconds_count")
        count = sample("moderation_messages_total", status="completed")
        duplicate = sample("moderation_messages_total", status="duplicate")
        for _ in range(2):
            await worker.process_message(db_pool, producer, AsyncMock(), message, cache)
        assert sample("moderation_task_e2e_seconds_count") - before == 1
        assert sample("moderation_messages_total", status="completed") - count == 1
        assert sample("moderation_messages_total", status="duplicate") - duplicate == 1
        assert trace_id.get() == "-"
        for name in ("services.moderation", "workers.outbox_relay", "workers.moderation_worker"):
            assert any(r.name == name and r.request_trace == "test-chain" for r in caplog.records)
    finally:
        await db_connection.execute(
            "delete from processed_events where event_id = $1", row["event_id"]
        )
        await db_connection.execute("delete from outbox where event_id = $1", row["event_id"])
        await db_connection.execute("delete from moderation_results where id = $1", task)


@pytest.fixture
def capture_trace(caplog):
    # Форматируем в момент записи, пока contextvar ещё не сброшена.
    formatter = JsonFormatter("test")

    def snapshot(record):
        record.request_trace = json.loads(formatter.format(record))["trace_id"]
        return True

    caplog.handler.addFilter(snapshot)
    try:
        yield
    finally:
        caplog.handler.removeFilter(snapshot)


@pytest.mark.integration
@pytest.mark.anyio
async def test_worker_timeout_metrics(db_pool, cache, kafka_message, monkeypatch):
    monkeypatch.setattr(settings, "MODEL_TIMEOUT_S", 0.001)
    monkeypatch.setattr(model, "sleep", asyncio.sleep)
    monkeypatch.setattr(worker, "backoff_delay", lambda _: 0)
    before = sample("moderation_retries_total")
    sent = sample("moderation_dlq_total")
    failed = sample("moderation_messages_total", status="failed")
    await worker.process_message(db_pool, AsyncMock(), AsyncMock(), kafka_message, cache)
    assert sample("moderation_retries_total") - before == 2
    assert sample("moderation_dlq_total") - sent == 1
    assert sample("moderation_messages_total", status="failed") - failed == 1


@pytest.mark.integration
@pytest.mark.anyio
async def test_close_during_prediction_frees_pool_and_prevents_cache_fill(
    db_pool, db_client, cache, db_item, monkeypatch
):
    entered = asyncio.Event()
    release = asyncio.Event()

    async def blocked_model(item):
        entered.set()
        await release.wait()
        return True

    monkeypatch.setattr(model, "predict", blocked_model)
    task = asyncio.create_task(prediction.get_prediction(db_pool, cache, db_item["id"]))
    await asyncio.wait_for(entered.wait(), timeout=1)
    try:
        assert db_pool.get_idle_size() == db_pool.get_size()
        assert db_client.post("/close", json={"item_id": db_item["id"]}).status_code == 204
    finally:
        release.set()
    assert await task is None
    assert await cache.get(f"item:{db_item['id']}") is None


@pytest.mark.anyio
async def test_cancelling_inference_returns_slot(item_data, monkeypatch):
    entered = asyncio.Event()
    slots = asyncio.Semaphore(1)
    before = sample("model_in_flight")

    async def predict(item):
        entered.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(model, "predict", predict)
    task = asyncio.create_task(run_model(ItemRequest(**item_data), slots))
    await asyncio.wait_for(entered.wait(), timeout=1)
    assert slots.locked()
    assert sample("model_in_flight") - before == 1
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not slots.locked()
    assert sample("model_in_flight") == before


@pytest.mark.integration
@pytest.mark.anyio
async def test_worker_releases_pool_and_discards_result_after_close(
    db_pool, db_client, cache, queued_event, kafka_message, monkeypatch, read_task
):
    entered = asyncio.Event()
    release = asyncio.Event()

    async def predict(item):
        entered.set()
        await release.wait()
        return True

    monkeypatch.setattr(model, "predict", predict)
    producer, consumer = AsyncMock(), AsyncMock()
    task = asyncio.create_task(
        worker.process_message(db_pool, producer, consumer, kafka_message, cache)
    )
    await asyncio.wait_for(entered.wait(), timeout=1)
    try:
        assert db_pool.get_idle_size() == db_pool.get_size()
        assert db_client.post("/close", json={"item_id": queued_event.item_id}).status_code == 204
    finally:
        release.set()
    await task
    producer.send_and_wait.assert_not_awaited()
    consumer.commit.assert_awaited_once()
    assert await read_task(queued_event.task_id) is None


@pytest.mark.integration
@pytest.mark.anyio
async def test_exhausted_real_pool(db_client, monkeypatch):
    # TestClient владеет отдельным циклом событий. Занимаем пул в его же цикле.
    pool = db_client.app.state.db_pool
    monkeypatch.setattr(settings, "DB_ACQUIRE_TIMEOUT_S", 0.02)

    async def occupy():
        return [await pool.acquire(timeout=1) for _ in range(pool.get_max_size())]

    async def release(connections):
        await asyncio.gather(*(pool.release(conn) for conn in connections))

    connections = db_client.portal.call(occupy)
    try:
        response = db_client.get("/simple_predict?item_id=1")
        assert response.status_code == 503
        assert response.json()["detail"] == "database unavailable"
        assert db_client.get("/health/live").status_code == 200
        assert db_client.get("/health/ready").status_code == 503
    finally:
        db_client.portal.call(release, connections)
    assert db_client.get("/health/ready").status_code == 200
