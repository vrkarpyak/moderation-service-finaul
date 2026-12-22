from asyncpg import Connection

import settings
from clients.redis import PredictionCache, invalidate
from models.schemas import ItemRequest


async def create_item(
    connection: Connection,
    *,
    seller_id: int,
    name: str,
    description: str,
    category: int,
    images_qty: int,
) -> int:
    return await connection.fetchval(
        """
        insert into advertisements (seller_id, name, description, category, images_qty)
        values ($1, $2, $3, $4, $5)
        returning id
        ;
        """,
        seller_id,
        name,
        description,
        category,
        images_qty,
    )


async def get_item_for_prediction(connection: Connection, item_id: int) -> ItemRequest | None:
    row = await connection.fetchrow(
        """
        select
            i.id as item_id
            , i.seller_id
            , u.is_verified as is_verified_seller
            , i.name
            , i.description
            , i.category
            , i.images_qty
        from advertisements     i
            join users u on u.id = i.seller_id
        where 1=1
            and i.id = $1
            and not i.is_closed
        for share of i
        ;
        """,
        item_id,
    )
    if row is None:
        return None
    return ItemRequest.model_validate(dict(row))


async def is_closed(connection: Connection, item_id: int) -> bool | None:
    return await connection.fetchval(
        "select is_closed from advertisements where id = $1 for share", item_id
    )


async def close_item(connection: Connection, cache: PredictionCache, item_id: int) -> bool:
    async with connection.transaction():
        found = await connection.fetchval(
            "update advertisements set is_closed = true where id = $1 returning id", item_id
        )
        if found is None:
            return False

        tasks = await connection.fetch(
            "delete from moderation_results where item_id = $1 returning id", item_id
        )
        await connection.execute(
            """
            delete from outbox
            where 1=1
                and topic = $2
                and key = $1
                and published_at is null
            ;
            """,
            str(item_id),
            settings.moderation_topic,
        )
        task_keys = [f"task:{task['id']}" for task in tasks]
        await invalidate(cache, f"item:{item_id}", f"input:{item_id}", *task_keys)
    return True
