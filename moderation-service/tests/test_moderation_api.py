import json

import pytest

from repositories import moderation, outbox
from settings import moderation_topic


@pytest.mark.integration
@pytest.mark.anyio
async def test_enqueue_task_and_outbox(read_task, db_connection, db_item, queued_event):
    task = await read_task(queued_event.task_id)
    row = await db_connection.fetchrow(
        "select topic, key, payload, created_at, published_at from outbox where event_id = $1",
        queued_event.event_id,
    )

    assert dict(task) == {
        "task_id": queued_event.task_id,
        "status": "pending",
        "is_violation": None,
        "error_message": None,
    }
    assert row["topic"] == moderation_topic
    assert row["key"] == str(db_item["id"])
    assert row["created_at"] == queued_event.created_at
    assert row["published_at"] is None
    assert json.loads(row["payload"]) == queued_event.model_dump(mode="json")


@pytest.mark.integration
@pytest.mark.anyio
async def test_enqueue_missing_item(db_client, db_connection, db_item):
    await db_connection.execute("delete from advertisements where id = $1", db_item["id"])

    response = db_client.post("/async_predict", json={"item_id": db_item["id"]})

    assert response.status_code == 404
    assert response.json() == {"detail": "item not found"}


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"item_id": None},
        {"item_id": 0},
        {"item_id": -1},
        {"item_id": True},
        {"item_id": 1.0},
        {"item_id": "1"},
        {"item_id": 2**63},
        {"item_id": 1, "extra": 0},
    ],
)
def test_invalid_enqueue_body(client, body):
    response = client.post("/async_predict", json=body)

    assert response.status_code == 400


@pytest.mark.integration
@pytest.mark.anyio
async def test_enqueue_rolls_back_if_outbox_insert_fails(
    db_client, db_connection, db_item, monkeypatch
):
    async def invalid_insert(connection, event):
        await connection.execute(
            "insert into outbox (event_id, key, payload) values ($1, $2, $3)",
            event.event_id,
            str(event.item_id),
            event.model_dump_json(),
        )

    monkeypatch.setattr(outbox, "enqueue", invalid_insert)

    response = db_client.post("/async_predict", json={"item_id": db_item["id"]})

    assert response.status_code == 500
    assert not await db_connection.fetchval(
        "select exists(select 1 from moderation_results where item_id = $1)", db_item["id"]
    )
    assert not await db_connection.fetchval(
        "select exists(select 1 from outbox where key = $1)", str(db_item["id"])
    )


@pytest.mark.integration
@pytest.mark.anyio
@pytest.mark.parametrize("status", ["pending", "completed", "failed"])
async def test_get_moderation_result(cache, db_client, db_connection, queued_event, status):
    result = False if status == "completed" else None
    error = "item not found" if status == "failed" else None
    if status == "completed":
        await moderation.complete_task(db_connection, cache, queued_event.task_id, result)
    elif status == "failed":
        await moderation.fail_task(db_connection, cache, queued_event, error)

    response = db_client.get(f"/moderation_result/{queued_event.task_id}")

    assert response.status_code == 200
    assert response.json() == {
        "task_id": queued_event.task_id,
        "status": status,
        "is_violation": result,
        "error_message": error,
    }


@pytest.mark.integration
@pytest.mark.anyio
async def test_unknown_task(db_client, db_connection, queued_event):
    await db_connection.execute(
        "delete from moderation_results where id = $1", queued_event.task_id
    )

    response = db_client.get(f"/moderation_result/{queued_event.task_id}")

    assert response.status_code == 404
    assert response.json() == {"detail": "task not found"}


@pytest.mark.parametrize("task_id", ["0", "-1", "abc", "1.0", "1.5", "true", str(2**63)])
def test_invalid_task_id(client, task_id):
    response = client.get(f"/moderation_result/{task_id}")

    assert response.status_code == 400
