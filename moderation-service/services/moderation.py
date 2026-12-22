import logging
from uuid import uuid4

from asyncpg import Pool

import settings
from clients.redis import PredictionCache
from models.schemas import ModerationAccepted, ModerationEvent, ModerationResult
from repositories import advertisements, moderation, outbox

logger = logging.getLogger(__name__)


async def submit(pool: Pool, item_id: int) -> ModerationAccepted | None:
    # Задача и событие либо появляются вместе, либо откатываются вместе.
    async with pool.acquire(timeout=settings.DB_ACQUIRE_TIMEOUT_S) as connection:
        async with connection.transaction():
            task = await moderation.create_task(connection, item_id)
            if task is None:
                return None
            event = ModerationEvent(
                event_id=uuid4(), task_id=task["id"], item_id=item_id, created_at=task["created_at"]
            )
            await outbox.enqueue(connection, event)
    logger.info(
        "enqueued task %s for item %s event %s", event.task_id, event.item_id, event.event_id
    )
    return ModerationAccepted(task_id=event.task_id)


async def result(pool: Pool, cache: PredictionCache, task_id: int) -> ModerationResult | None:
    return await moderation.get_result(pool, cache, task_id)


async def close(pool: Pool, cache: PredictionCache, item_id: int) -> bool:
    async with pool.acquire(timeout=settings.DB_ACQUIRE_TIMEOUT_S) as connection:
        return await advertisements.close_item(connection, cache, item_id)
