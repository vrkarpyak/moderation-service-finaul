import asyncpg
import pytest

from models.schemas import ItemRequest
from repositories import advertisements

pytestmark = [pytest.mark.anyio, pytest.mark.integration]


async def test_create_user(db_connection, db_user):
    row = await db_connection.fetchrow(
        """
        select
            id
            , first_name
            , last_name
            , is_verified
            , violations_qty
        from users
        where 1=1
            and id = $1
        ;
        """,
        db_user["id"],
    )

    assert dict(row) == db_user


async def test_create_item_and_read_prediction_data(db_connection, db_user, db_item):
    item = await advertisements.get_item_for_prediction(db_connection, db_item["id"])

    assert item == ItemRequest(
        item_id=db_item["id"],
        seller_id=db_user["id"],
        is_verified_seller=db_user["is_verified"],
        name=db_item["name"],
        description=db_item["description"],
        category=db_item["category"],
        images_qty=db_item["images_qty"],
    )


async def test_item_requires_existing_seller(db_connection):
    with pytest.raises(asyncpg.ForeignKeyViolationError):
        await advertisements.create_item(
            db_connection,
            seller_id=0,
            name="велосипед",
            description="продаю велосипед",
            category=2,
            images_qty=0,
        )
