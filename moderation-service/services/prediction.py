import asyncio
from hashlib import sha256

from asyncpg import Pool

import settings
from clients import redis
from clients.redis import PredictionCache
from models.schemas import ItemRequest
from repositories import advertisements
from services.inference import run_model


async def get_prediction(
    pool: Pool,
    cache: PredictionCache,
    item_id: int,
    item: ItemRequest | None = None,
    *,
    slots: asyncio.Semaphore | None = None,
) -> bool | None:
    from_db = item is None
    if from_db:
        key = f"item:{item_id}"
        fingerprint = None
    else:
        key = f"input:{item_id}"
        fingerprint = sha256(item.model_dump_json().encode()).hexdigest()

    cached = await redis.read(cache, key, fingerprint)
    if cached is not None:
        return cached["is_violation"]

    async with pool.acquire(timeout=settings.DB_ACQUIRE_TIMEOUT_S) as connection:
        if from_db:
            item = await advertisements.get_item_for_prediction(connection, item_id)
            if item is None:
                return None
        elif await advertisements.is_closed(connection, item_id):
            return None

    result = await run_model(item, slots)

    # Между чтением и расчётом мог пройти /close. Короткая блокировка
    # сериализует только проверку и заполнение кэша с закрытием объявления.
    async with pool.acquire(timeout=settings.DB_ACQUIRE_TIMEOUT_S) as connection:
        async with connection.transaction():
            closed = await advertisements.is_closed(connection, item_id)
            if closed or (from_db and closed is None):
                return None
            await redis.write(cache, key, {"is_violation": result, "fingerprint": fingerprint})
    return result
