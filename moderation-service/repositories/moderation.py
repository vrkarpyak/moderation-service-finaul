from uuid import UUID

from asyncpg import Connection, Pool, Record

import settings
from clients.redis import (
    PredictionCache,
    invalidate,
    pending_ttl,
    read,
    result_ttl,
    write,
)
from models.schemas import ModerationEventIds, ModerationResult


async def create_task(connection: Connection, item_id: int) -> Record | None:
    return await connection.fetchrow(
        """
        insert into moderation_results (item_id)
        select id
        from advertisements
        where 1=1
            and id = $1
            and not is_closed
        for share
        returning id, created_at
        ;
        """,
        item_id,
    )


async def get_result(pool: Pool, cache: PredictionCache, task_id: int) -> ModerationResult | None:
    key = f"task:{task_id}"
    cached = await read(cache, key)
    if cached is not None:
        return ModerationResult.model_validate(cached)

    query = """
        select
            id as task_id
            , status
            , is_violation
            , error_message
        from moderation_results
        where 1=1
            and id = $1
    """
    async with pool.acquire(timeout=settings.DB_ACQUIRE_TIMEOUT_S) as connection:
        async with connection.transaction():
            row = await connection.fetchrow(query + " for share skip locked", task_id)
            if row is None:
                # Воркер мог заблокировать строку при сохранении результата.
                # Читаем последний зафиксированный статус без ожидания и кэширования.
                row = await connection.fetchrow(query, task_id)
                return ModerationResult(**dict(row)) if row else None
            result = ModerationResult(**dict(row))
            ttl = pending_ttl if result.status == "pending" else result_ttl
            await write(cache, key, result.model_dump(), ttl)
            return result


async def lock_task(connection: Connection, task_id: int) -> Record | None:
    return await connection.fetchrow(
        """
        select
            item_id
            , status
        from moderation_results
        where 1=1
            and id = $1
        for update
        ;
        """,
        task_id,
    )


async def claim_event(connection: Connection, event_id: UUID) -> bool:
    inserted = await connection.fetchval(
        """
        insert into processed_events (event_id)
        values ($1)
        on conflict (event_id) do nothing
        returning event_id
        ;
        """,
        event_id,
    )
    return inserted is not None


async def complete_task(
    connection: Connection, cache: PredictionCache, task_id: int, result: bool
) -> None:
    await connection.execute(
        """
        update moderation_results
        set status = 'completed'
            , is_violation = $2
            , processed_at = now()
        where 1=1
            and id = $1
        ;
        """,
        task_id,
        result,
    )
    await invalidate(cache, f"task:{task_id}")


async def fail_task(
    connection: Connection, cache: PredictionCache, event: ModerationEventIds, error_message: str
) -> None:
    await connection.execute(
        """
        update moderation_results
        set status = 'failed'
            , error_message = $3
            , processed_at = now()
        where 1=1
            and id = $1
            and item_id = $2
            and status = 'pending'
        ;
        """,
        event.task_id,
        event.item_id,
        error_message,
    )
    await invalidate(cache, f"task:{event.task_id}")


async def is_processed(connection: Connection, event_id: UUID) -> bool:
    return await connection.fetchval(
        "select exists(select 1 from processed_events where event_id = $1)", event_id
    )
