import json
import logging
from contextlib import asynccontextmanager
from time import monotonic

from prometheus_client import Counter
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import RedisError

import settings

logger = logging.getLogger(__name__)
requests = Counter("cache_requests_total", "Cache lookups and operation errors", ["result"])
for outcome in ("hit", "miss", "error"):
    requests.labels(outcome)

# За 5 минут повторные запросы обычно успевают использовать одно предсказание.
# Короткий TTL для pending ограничивает время жизни промежуточного статуса.
result_ttl = 300
pending_ttl = 5
errors = (RedisError, OSError, TimeoutError, ValueError)


class PredictionCache:
    def __init__(self, client: Redis, prefix: str):
        self.client = client
        self.prefix = prefix
        self.invalid: dict[str, float] = {}

    def key(self, name: str) -> str:
        return f"{self.prefix}:{name}"

    async def ping(self) -> bool:
        return await self.client.ping()

    async def get(self, name: str) -> dict | None:
        # После сбоя DEL не используем старое значение при восстановлении Redis.
        if name in self.invalid:
            if self.invalid[name] > monotonic():
                await self.delete(name)
            self.invalid.pop(name, None)
            return None
        data = await self.client.get(self.key(name))
        if data is None:
            return None
        value = json.loads(data)
        if not isinstance(value, dict):
            raise ValueError("invalid cache payload")
        return value

    async def set(self, name: str, data: dict, ttl: int = result_ttl) -> None:
        await self.client.set(self.key(name), json.dumps(data), ex=ttl)

    async def delete(self, *names: str) -> None:
        await self.client.delete(*(self.key(name) for name in names))


def record_error(operation: str):
    requests.labels("error").inc()
    logger.warning("cache %s failed", operation, exc_info=True)


async def read(cache: PredictionCache, key: str, fingerprint: str | None = None):
    try:
        data = await cache.get(key)
    except errors:
        record_error("read")
        return None
    if data is not None and data.get("fingerprint") == fingerprint:
        requests.labels("hit").inc()
        return data
    requests.labels("miss").inc()
    return None


async def write(cache: PredictionCache, key: str, data: dict, ttl: int = result_ttl):
    try:
        await cache.set(key, data, ttl)
    except errors:
        record_error("write")


async def invalidate(cache: PredictionCache, *keys: str):
    try:
        await cache.delete(*keys)
    except errors:
        record_error("delete")
        now = monotonic()
        cache.invalid = {k: t for k, t in cache.invalid.items() if t > now}
        cache.invalid.update(dict.fromkeys(keys, now + result_ttl))


@asynccontextmanager
async def open_cache():
    url = settings.redis_url()
    async with Redis.from_url(
        url,
        socket_connect_timeout=settings.REDIS_TIMEOUT_S,
        socket_timeout=settings.REDIS_TIMEOUT_S,
        retry=Retry(NoBackoff(), 0),
    ) as client:
        yield PredictionCache(client, settings.redis_prefix())
