import asyncio
import logging

import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from prometheus_client import Gauge, start_http_server

import settings
from clients.kafka import open_producer
from clients.postgres import create_database_pool, transient_db_errors
from observability.tracing import configure_logging, trace
from repositories import outbox

logger = logging.getLogger(__name__)
poll_interval = 1.0
reconnect_interval = 3.0
relay_errors = (KafkaError, asyncpg.PostgresError, *transient_db_errors)
unpublished = Gauge("outbox_unpublished", "Unpublished outbox rows")
oldest = Gauge("outbox_oldest_unpublished_age_seconds", "Age of oldest unpublished row")


async def publish_batch(pool: asyncpg.Pool, producer: AIOKafkaProducer, limit: int = 20) -> int:
    async with pool.acquire(timeout=settings.DB_ACQUIRE_TIMEOUT_S) as connection:
        async with connection.transaction():
            rows = await outbox.lock_unpublished(connection, limit)
            for row in rows:
                with trace(row["trace_id"]) as current:
                    await producer.send_and_wait(
                        row["topic"],
                        key=row["key"].encode(),
                        value=row["payload"].encode(),
                        headers=[("trace_id", current.encode())],
                    )
                    logger.info("published event %s to %s", row["event_id"], row["topic"])
            if rows:
                await outbox.mark_published(connection, [row["event_id"] for row in rows])
    return len(rows)


async def update_metrics(pool):
    async with pool.acquire(timeout=settings.DB_ACQUIRE_TIMEOUT_S) as connection:
        row = await outbox.backlog(connection)
    unpublished.set(row["size"])
    oldest.set(max(0, row["age"]))


async def monitor(pool):
    # Даже когда Kafka недоступна, график должен показывать рост очереди.
    while True:
        try:
            await update_metrics(pool)
        except (asyncpg.PostgresError, *transient_db_errors) as error:
            logger.warning("outbox metrics unavailable: %s", error)
        await asyncio.sleep(poll_interval)


async def main() -> None:
    start_http_server(settings.RELAY_METRICS_PORT)
    async with create_database_pool() as pool, asyncio.TaskGroup() as group:
        group.create_task(monitor(pool))
        while True:
            try:
                async with open_producer() as producer:
                    logger.info("outbox relay started")
                    while True:
                        if await publish_batch(pool, producer) == 0:
                            await asyncio.sleep(poll_interval)
            except relay_errors as error:
                logger.warning("outbox relay will retry in %s s: %s", reconnect_interval, error)
                await asyncio.sleep(reconnect_interval)


if __name__ == "__main__":
    configure_logging("relay")
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
