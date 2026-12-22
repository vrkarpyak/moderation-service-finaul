import fcntl
import json
from unittest.mock import AsyncMock, Mock

import pytest

from jobs import moderation_monitor as monitor
from repositories import moderation
from services import audit


@pytest.mark.integration
@pytest.mark.anyio
async def test_simple_prediction_is_audited(db_client, db_item, prediction_log):
    response = db_client.get("/simple_predict", params={"item_id": db_item["id"]})

    assert response.status_code == 200
    record = json.loads(prediction_log.read_text(encoding="utf-8"))
    assert record["timestamp"]
    assert record["item_id"] == db_item["id"]
    assert record["is_violation"] is response.json()
    assert record["endpoint"] == "/simple_predict"


def test_predict_is_audited(client, item_data, prediction_log):
    response = client.post("/predict", json=item_data)

    assert response.status_code == 200
    record = json.loads(prediction_log.read_text(encoding="utf-8"))
    assert record["item_id"] == item_data["item_id"]
    assert record["is_violation"] is response.json()
    assert record["endpoint"] == "/predict"


def test_audit_error_does_not_change_prediction(client, item_data, monkeypatch):
    monkeypatch.setattr(audit, "append_json_line", Mock(side_effect=OSError("disk unavailable")))
    response = client.post("/predict", json=item_data)

    assert response.status_code == 200
    assert response.json() is False


@pytest.mark.integration
@pytest.mark.anyio
async def test_monitor_reports_backlog(cache, db_connection, db_client, queued_event, queue_task):
    failed = await queue_task()
    await moderation.fail_task(db_connection, cache, failed, "item not found")
    await db_connection.execute(
        "update moderation_results set created_at = now() - interval '11 minutes' where id = $1",
        queued_event.task_id,
    )
    await db_connection.execute(
        "update outbox set created_at = now() - interval '2 minutes' where event_id = $1",
        queued_event.event_id,
    )

    metrics = await monitor.read_metrics()

    assert metrics["pending_count"] == 1
    assert metrics["oldest_pending_seconds"] >= 11 * 60
    assert metrics["unpublished_count"] == 2
    assert metrics["oldest_unpublished_seconds"] >= 2 * 60
    assert metrics["failed_last_hour"] == 1
    assert metrics["alert"] is True


def test_monitor_logs_database_failure(tmp_path, monkeypatch):
    monkeypatch.setattr(monitor, "logs_dir", tmp_path)
    monkeypatch.setattr(
        monitor, "read_metrics", AsyncMock(side_effect=ConnectionRefusedError("offline"))
    )

    monitor.main()

    record = json.loads((tmp_path / "moderation_monitor.log").read_text())
    assert record["ok"] is False
    assert record["error"] == "offline"


def test_monitor_skips_overlapping_execution(tmp_path, monkeypatch):
    monkeypatch.setattr(monitor, "logs_dir", tmp_path)
    read_metrics = AsyncMock()
    monkeypatch.setattr(monitor, "read_metrics", read_metrics)

    with (tmp_path / "moderation_monitor.lock").open("a") as lock_file:
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        monitor.main()

    read_metrics.assert_not_awaited()
    assert not (tmp_path / "moderation_monitor.log").exists()
