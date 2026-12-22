import asyncio
import base64
import json
import logging
import random
import signal
from datetime import datetime, timezone

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord, TopicPartition
from aiokafka.errors import KafkaError
from prometheus_client import Counter, Histogram, start_http_server
from pydantic import ValidationError
from redis.exceptions import RedisError

import settings
from clients.kafka import create_consumer, open_producer
from clients.postgres import create_database_pool, transient_db_errors
from clients.redis import PredictionCache, open_cache
from models.schemas import ModerationEvent, ModerationEventIds
from observability.tracing import configure_logging, trace, trace_id
from repositories import advertisements, moderation
from services import model
from settings import moderation_dlq_topic

messages_total = Counter("moderation_messages_total", "Message outcomes", ["status"])
for status in ("completed", "duplicate", "failed"):
    messages_total.labels(status)
retries = Counter("moderation_retries_total", "Repeated attempts after temporary failures")
dlq = Counter("moderation_dlq_total", "Acknowledged DLQ publishes")
e2e = Histogram(
    "moderation_task_e2e_seconds",
    "Task creation to committed result",
    buckets=(0.1, 0.25, 0.5, 1, 2, 3, 5, 10, 15, 30, 60, 120, 300, 600, 1800),
)

logger = logging.getLogger(__name__)
max_attempts = 3
backoff_base = 0.5
backoff_max_delay = 10.0
backoff_jitter = 0.25
reconnect_interval = 3.0
delivery_errors = (KafkaError, RedisError, asyncpg.PostgresError, *transient_db_errors)


class TemporaryModerationError(Exception):
    pass


class PermanentModerationError(Exception):
    pass


def backoff_delay(attempt: int) -> float:
    exponential_delay = min(backoff_base * 2**attempt, backoff_max_delay)
    return exponential_delay + random.uniform(0, backoff_jitter)


async def handle_event(pool: asyncpg.Pool, cache: PredictionCache, event: ModerationEvent) -> None:
    try:
        # Не держим транзакцию и соединение во время вызова модели.
        async with pool.acquire(timeout=settings.DB_ACQUIRE_TIMEOUT_S) as connection:
            if await moderation.is_processed(connection, event.event_id):
                messages_total.labels("duplicate").inc()
                logger.info("skipped duplicate event %s", event.event_id)
                return
            item = await advertisements.get_item_for_prediction(connection, event.item_id)
            if item is None and not await advertisements.is_closed(connection, event.item_id):
                raise PermanentModerationError("item not found")

        if item is not None:
            try:
                result = await model.predict_with_timeout(item)
            except (TemporaryModerationError, PermanentModerationError):
                raise
            except model.ModelError as error:
                raise TemporaryModerationError(str(error)) from error
            except Exception as error:
                raise PermanentModerationError(str(error) or type(error).__name__) from error

        # Финальная проверка защищает от повторной доставки и закрытия во время расчёта.
        async with pool.acquire(timeout=settings.DB_ACQUIRE_TIMEOUT_S) as connection:
            async with connection.transaction():
                claimed = await moderation.claim_event(connection, event.event_id)
                closed = await advertisements.is_closed(connection, event.item_id)
                if not claimed or closed:
                    outcome = "duplicate"
                elif closed is None or item is None:
                    raise PermanentModerationError("item not found")
                else:
                    task = await moderation.lock_task(connection, event.task_id)
                    if task is None or task["item_id"] != event.item_id:
                        raise PermanentModerationError("task does not match the event")
                    if task["status"] == "pending":
                        await moderation.complete_task(connection, cache, event.task_id, result)
                        outcome = "completed"
                    else:
                        outcome = "duplicate"
        messages_total.labels(outcome).inc()
        if outcome == "completed":
            e2e.observe(max(0, (datetime.now(timezone.utc) - event.created_at).total_seconds()))
        logger.info("%s task %s event %s", outcome, event.task_id, event.event_id)
    except transient_db_errors as error:
        raise TemporaryModerationError(str(error) or type(error).__name__) from error


async def handle_with_retry(
    pool: asyncpg.Pool, cache: PredictionCache, event: ModerationEvent
) -> tuple[TemporaryModerationError | PermanentModerationError | None, int]:
    attempt = 1
    while True:
        try:
            await handle_event(pool, cache, event)
            return None, attempt
        except PermanentModerationError as error:
            return error, attempt
        except TemporaryModerationError as error:
            if attempt == max_attempts:
                return error, attempt
            delay = backoff_delay(attempt - 1)
            logger.warning(
                "task %s failed on attempt %s, retry in %.2fs: %s",
                event.task_id,
                attempt,
                delay,
                error,
            )
            await asyncio.sleep(delay)
            retries.inc()
            attempt += 1


async def send_to_dlq(
    producer: AIOKafkaProducer, message: ConsumerRecord, error: Exception, attempts: int
) -> None:
    original = None
    if message.value is not None:
        try:
            original = message.value.decode("utf-8")
        except UnicodeDecodeError:
            original = {"base64": base64.b64encode(message.value).decode("ascii")}

    payload = {
        "original": original,
        "error_type": type(error).__name__,
        "error": str(error),
        "attempts": attempts,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "source": {
            "topic": message.topic,
            "partition": message.partition,
            "offset": message.offset,
        },
    }
    await producer.send_and_wait(
        moderation_dlq_topic,
        key=message.key,
        value=json.dumps(payload).encode(),
        headers=[("trace_id", trace_id.get().encode())],
    )
    dlq.inc()


async def finalize_failure(
    pool: asyncpg.Pool,
    cache: PredictionCache,
    producer: AIOKafkaProducer,
    message: ConsumerRecord,
    event: ModerationEventIds | None,
    error: Exception,
    attempts: int,
    stop_requested: asyncio.Event | None = None,
) -> None:
    while True:
        try:
            if event is None:
                await send_to_dlq(producer, message, error, attempts)
            else:
                async with pool.acquire(timeout=settings.DB_ACQUIRE_TIMEOUT_S) as connection:
                    async with connection.transaction():
                        if not await moderation.claim_event(connection, event.event_id):
                            messages_total.labels("duplicate").inc()
                            logger.info("skipped duplicate event %s", event.event_id)
                            return
                        await moderation.fail_task(connection, cache, event, str(error))
                        await send_to_dlq(producer, message, error, attempts)
            messages_total.labels("failed").inc()
            logger.warning(
                "sent %s:%s:%s to dlq: %s",
                message.topic,
                message.partition,
                message.offset,
                error,
            )
            return
        except delivery_errors as delivery_error:
            if stop_requested is not None and stop_requested.is_set():
                raise
            logger.warning("could not finish failure handling, will retry: %s", delivery_error)
            await asyncio.sleep(reconnect_interval)


async def process_message(
    pool: asyncpg.Pool,
    producer: AIOKafkaProducer,
    consumer: AIOKafkaConsumer,
    message: ConsumerRecord,
    cache: PredictionCache,
    stop_requested: asyncio.Event | None = None,
) -> None:
    headers = dict(getattr(message, "headers", None) or [])
    raw = headers.get("trace_id") or b""
    with trace(raw.decode("ascii", errors="replace")):
        await process_traced(pool, producer, consumer, message, cache, stop_requested)


async def process_traced(pool, producer, consumer, message, cache, stop_requested):
    try:
        event = ModerationEvent.model_validate_json(message.value)
    except ValidationError as error:
        try:
            event_ids = ModerationEventIds.model_validate_json(message.value)
        except ValidationError:
            event_ids = None
        await finalize_failure(
            pool,
            cache,
            producer,
            message,
            event_ids,
            PermanentModerationError(f"invalid message: {error}"),
            1,
            stop_requested,
        )
    else:
        error, attempts = await handle_with_retry(pool, cache, event)
        if error is not None:
            await finalize_failure(
                pool, cache, producer, message, event, error, attempts, stop_requested
            )

    partition = TopicPartition(message.topic, message.partition)
    await asyncio.wait_for(consumer.commit({partition: message.offset + 1}), timeout=10)


async def run_worker(stop_requested: asyncio.Event) -> None:
    async with create_database_pool() as pool, open_cache() as cache:
        while not stop_requested.is_set():
            try:
                async with open_producer() as producer:
                    if stop_requested.is_set():
                        return
                    consumer = create_consumer()
                    try:
                        await asyncio.wait_for(consumer.start(), timeout=10)
                        logger.info("moderation worker started")
                        while not stop_requested.is_set():
                            batches = await consumer.getmany(timeout_ms=500, max_records=1)
                            for messages in batches.values():
                                for message in messages:
                                    if stop_requested.is_set():
                                        return
                                    await process_message(
                                        pool, producer, consumer, message, cache, stop_requested
                                    )
                    finally:
                        await consumer.stop()
            except delivery_errors as error:
                if stop_requested.is_set():
                    logger.warning("shutdown left the current offset unconfirmed: %s", error)
                    return
                logger.warning("moderation worker will reconnect: %s", error)
                try:
                    await asyncio.wait_for(stop_requested.wait(), timeout=reconnect_interval)
                except TimeoutError:
                    pass


async def main() -> None:
    start_http_server(settings.WORKER_METRICS_PORT)
    loop = asyncio.get_running_loop()
    stop_requested = asyncio.Event()
    stop_signals = (signal.SIGTERM, signal.SIGINT)
    for stop_signal in stop_signals:
        loop.add_signal_handler(stop_signal, stop_requested.set)
    try:
        await run_worker(stop_requested)
    finally:
        for stop_signal in stop_signals:
            loop.remove_signal_handler(stop_signal)
    logger.info("moderation worker stopped")


if __name__ == "__main__":
    configure_logging("worker", filename=f"worker-{settings.WORKER_METRICS_PORT}")
    asyncio.run(main())
