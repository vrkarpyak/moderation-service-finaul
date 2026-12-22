import asyncio

import pytest

from jobs import outbox_cleanup

pytestmark = [pytest.mark.anyio, pytest.mark.integration]


async def test_cleanup_deletes_only_expired_rows(db_connection, queued_event, queue_task):
    recent = await queue_task()
    unpublished = await queue_task()
    await db_connection.execute(
        "update outbox set published_at = now() - interval '25 hours' where event_id = $1",
        queued_event.event_id,
    )
    await db_connection.execute(
        "update outbox set published_at = now() - interval '23 hours' where event_id = $1",
        recent.event_id,
    )
    await db_connection.execute(
        "update outbox set created_at = now() - interval '8 days' where event_id = $1",
        unpublished.event_id,
    )
    await db_connection.execute(
        """
        insert into processed_events (event_id, processed_at)
        values ($1, now() - interval '8 days'), ($2, now() - interval '6 days')
        """,
        queued_event.event_id,
        recent.event_id,
    )

    await outbox_cleanup.main()
    await outbox_cleanup.main()

    outbox_ids = {
        row["event_id"] for row in await db_connection.fetch("select event_id from outbox")
    }
    processed_ids = {
        row["event_id"]
        for row in await db_connection.fetch("select event_id from processed_events")
    }
    assert outbox_ids == {recent.event_id, unpublished.event_id}
    assert processed_ids == {recent.event_id}


async def test_cleanup_skips_when_lock_is_held(db_connection, queued_event):
    lock_id = outbox_cleanup.cleanup_lock_id
    await db_connection.execute(
        "update outbox set published_at = now() - interval '25 hours' where event_id = $1",
        queued_event.event_id,
    )
    assert await db_connection.fetchval("select pg_try_advisory_lock($1::bigint)", lock_id)
    try:
        await asyncio.wait_for(outbox_cleanup.main(), timeout=2)
        assert await db_connection.fetchval(
            "select exists(select 1 from outbox where event_id = $1)", queued_event.event_id
        )
    finally:
        await db_connection.fetchval("select pg_advisory_unlock($1::bigint)", lock_id)

    await outbox_cleanup.main()
    assert not await db_connection.fetchval(
        "select exists(select 1 from outbox where event_id = $1)", queued_event.event_id
    )
