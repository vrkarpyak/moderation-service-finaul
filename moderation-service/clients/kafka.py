import os
from contextlib import asynccontextmanager

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from settings import KAFKA_GROUP, kafka_brokers, moderation_topic


@asynccontextmanager
async def open_producer():
    producer = AIOKafkaProducer(
        bootstrap_servers=kafka_brokers(), acks="all", request_timeout_ms=5000
    )
    try:
        await producer.start()
        yield producer
    finally:
        await producer.stop()


def create_consumer() -> AIOKafkaConsumer:
    return AIOKafkaConsumer(
        moderation_topic,
        bootstrap_servers=kafka_brokers(),
        group_id=KAFKA_GROUP,
        client_id=f"moderation-worker-{os.getpid()}",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        request_timeout_ms=5000,
    )
