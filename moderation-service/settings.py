import os
from pathlib import Path

moderation_topic = os.getenv("MODERATION_TOPIC", "moderation.requests")
moderation_dlq_topic = os.getenv("MODERATION_DLQ_TOPIC", "moderation.requests.dlq")
logs_dir = Path(os.getenv("LOGS_DIR", Path(__file__).resolve().parent / "logs"))
KAFKA_GROUP = os.getenv("KAFKA_GROUP", "moderation-worker")
WORKER_METRICS_PORT = int(os.getenv("WORKER_METRICS_PORT", "8001"))
RELAY_METRICS_PORT = int(os.getenv("RELAY_METRICS_PORT", "8002"))
DB_POOL_SIZE = int(os.getenv("DB_POOL_SIZE", "10"))
REDIS_TIMEOUT_S = float(os.getenv("REDIS_TIMEOUT_S", "0.15"))


def database_url() -> str:
    return os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5435/hw")


def redis_url() -> str:
    return os.getenv("REDIS_URL", "redis://localhost:6379/0")


def redis_prefix() -> str:
    return os.getenv("REDIS_PREFIX", "moderation:final")


def kafka_brokers() -> str:
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


MODEL_DELAY_MIN_S = float(os.getenv("MODEL_DELAY_MIN_S", "0.1"))
MODEL_DELAY_MAX_S = float(os.getenv("MODEL_DELAY_MAX_S", "6"))
MODEL_FAILURE_RATE = float(os.getenv("MODEL_FAILURE_RATE", "0"))
MODEL_TIMEOUT_S = float(os.getenv("MODEL_TIMEOUT_S", "3"))
MODEL_MAX_CONCURRENCY = int(os.getenv("MODEL_MAX_CONCURRENCY", "8"))
MODEL_QUEUE_TIMEOUT_S = float(os.getenv("MODEL_QUEUE_TIMEOUT_S", "0.05"))
DB_ACQUIRE_TIMEOUT_S = float(os.getenv("DB_ACQUIRE_TIMEOUT_S", "0.5"))

if not 0 <= MODEL_DELAY_MIN_S <= MODEL_DELAY_MAX_S:
    raise ValueError("invalid model delay range")
if not 0 <= MODEL_FAILURE_RATE <= 1:
    raise ValueError("MODEL_FAILURE_RATE must be in [0, 1]")
if MODEL_MAX_CONCURRENCY < 0 or MODEL_QUEUE_TIMEOUT_S < 0:
    raise ValueError("model concurrency and queue timeout must be non-negative")
if MODEL_TIMEOUT_S <= 0 or DB_ACQUIRE_TIMEOUT_S <= 0:
    raise ValueError("model and database timeouts must be positive")
if DB_POOL_SIZE < 1 or REDIS_TIMEOUT_S <= 0:
    raise ValueError("pool size and Redis timeout must be positive")
