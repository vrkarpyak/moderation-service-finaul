"""Запуск из корня проекта через python -m scripts.seed."""

import argparse
import asyncio
import json
from pathlib import Path

import asyncpg

from clients.postgres import get_database_url


async def seed(count: int):
    if count <= 0:
        raise ValueError("count must be positive")
    connection = await asyncpg.connect(get_database_url(), timeout=5)
    try:
        async with connection.transaction():
            seller = await connection.fetchval(
                """
                insert into users (first_name, last_name, is_verified, violations_qty)
                values ('нагрузочный', 'тест', false, 0)
                returning id
                """
            )
            rows = await connection.fetch(
                """
                insert into advertisements (seller_id, name, description, category, images_qty)
                select $1, 'объявление ' || n, 'тестовое описание', 1, n % 3
                from generate_series(1, $2::integer) as n
                returning id
                """,
                seller,
                count,
            )
    finally:
        await connection.close()

    ids = [row["id"] for row in rows]
    path = Path(__file__).resolve().parents[1] / "load" / "items.json"
    path.write_text(json.dumps(ids))
    print(f"{len(ids)} items in {path}, first item_id={ids[0]}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=1000)
    asyncio.run(seed(parser.parse_args().count))
