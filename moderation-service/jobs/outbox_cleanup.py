import asyncio
import logging

import asyncpg

from clients.postgres import get_database_url
from observability.tracing import configure_logging, trace

logger = logging.getLogger(__name__)
cleanup_lock_id = 5_000_001


async def main() -> None:
    connection = await asyncpg.connect(get_database_url(), timeout=5, command_timeout=30)
    try:
        if not await connection.fetchval(
            "select pg_try_advisory_lock($1::bigint)", cleanup_lock_id
        ):
            logger.info("another outbox cleanup is running")
            return

        async with connection.transaction():
            outbox_status = await connection.execute(
                """
                delete from outbox
                where 1=1
                    and published_at < now() - interval '24 hours'
                ;
                """
            )
            processed_status = await connection.execute(
                """
                delete from processed_events
                where 1=1
                    and processed_at < now() - interval '7 days'
                ;
                """
            )
        logger.info(
            "cleanup finished: outbox %s, processed_events %s", outbox_status, processed_status
        )
    finally:
        await connection.close()


if __name__ == "__main__":
    configure_logging("outbox_cleanup")
    with trace(None):
        asyncio.run(main())
