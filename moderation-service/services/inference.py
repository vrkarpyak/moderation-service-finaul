import asyncio

import settings
from models.schemas import ItemRequest
from observability import metrics
from services import model


class ModelBusy(Exception):
    pass


async def run_model(item: ItemRequest, limit: asyncio.Semaphore | None) -> bool:
    if limit is not None:
        try:
            async with asyncio.timeout(settings.MODEL_QUEUE_TIMEOUT_S):
                await limit.acquire()
        except TimeoutError as error:
            metrics.model_rejected.inc()
            raise ModelBusy from error

    try:
        with metrics.model_in_flight.track_inprogress(), metrics.model_duration.time():
            result = await model.predict_with_timeout(item)
    except model.ModelTimeout:
        metrics.predictions.labels("timeout").inc()
        raise
    except Exception:
        metrics.predictions.labels("error").inc()
        raise
    else:
        metrics.predictions.labels("violation" if result else "ok").inc()
        return result
    finally:
        if limit is not None:
            limit.release()
