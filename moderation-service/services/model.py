import asyncio
from asyncio import sleep
from random import random, uniform

import settings
from models.schemas import ItemRequest


class ModelError(Exception):
    pass


class ModelTimeout(ModelError):
    pass


async def predict(item: ItemRequest) -> bool:
    # Отмена корутины останавливает и задержку. Синхронный sleep в потоке
    # продолжил бы занимать ресурсы даже после возврата 503.
    await sleep(uniform(settings.MODEL_DELAY_MIN_S, settings.MODEL_DELAY_MAX_S))
    if random() < settings.MODEL_FAILURE_RATE:
        raise ModelError("model unavailable")
    return not item.is_verified_seller and item.images_qty == 0


async def predict_with_timeout(item: ItemRequest) -> bool:
    try:
        async with asyncio.timeout(settings.MODEL_TIMEOUT_S):
            return await predict(item)
    except TimeoutError as error:
        raise ModelTimeout("prediction timed out") from error
