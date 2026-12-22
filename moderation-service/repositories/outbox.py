from uuid import UUID

from asyncpg import Connection, Record

from models.schemas import ModerationEvent
from observability.tracing import trace_id
from settings import moderation_topic


async def enqueue(connection: Connection, event: ModerationEvent) -> None:
    await connection.execute(
        """
        insert into outbox (event_id, topic, key, payload, created_at, trace_id)
        values ($1, $2, $3, $4, $5, $6)
        ;
        """,
        event.event_id,
        moderation_topic,
        str(event.item_id),
        event.model_dump_json(),
        event.created_at,
        trace_id.get(),
    )


async def lock_unpublished(connection: Connection, limit: int) -> list[Record]:
    return await connection.fetch(
        """
        select
            event_id
            , topic
            , key
            , payload
            , trace_id
        from outbox
        where 1=1
            and published_at is null
        order by created_at, event_id
        limit $1
        for update skip locked
        ;
        """,
        limit,
    )


async def mark_published(connection: Connection, event_ids: list[UUID]) -> None:
    await connection.execute(
        """
        update outbox
        set published_at = now()
        where 1=1
            and event_id = any($1::uuid[])
        ;
        """,
        event_ids,
    )


async def backlog(connection: Connection) -> Record:
    return await connection.fetchrow(
        """
        select
            count(*) as size
            , coalesce(extract(epoch from now() - min(created_at)), 0)::double precision as age
        from outbox
        where published_at is null
        """
    )
