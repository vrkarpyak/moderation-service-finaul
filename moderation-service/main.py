import asyncio
import logging
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request, Response
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.exceptions import RedisError

import settings
from clients.postgres import create_database_pool, transient_db_errors
from clients.redis import open_cache
from observability import metrics
from observability.middleware import RequestMiddleware
from observability.tracing import configure_logging
from routes import moderation, predict
from services.inference import ModelBusy
from services.model import ModelError


@asynccontextmanager
async def lifespan(app: FastAPI):
    configure_logging("api")
    async with create_database_pool() as pool, open_cache() as cache:
        app.state.db_pool = pool
        app.state.cache = cache
        limit = settings.MODEL_MAX_CONCURRENCY
        app.state.model_slots = asyncio.Semaphore(limit) if limit else None
        metrics.model_limit.set(limit)
        yield


app = FastAPI(title="Модерация объявлений", version="1.0.0", lifespan=lifespan)
app.add_middleware(RequestMiddleware)
app.include_router(predict.router)
app.include_router(moderation.router)
logger = logging.getLogger(__name__)


@app.get("/")
async def root():
    return {"message": "Hello World"}


@app.get("/metrics", include_in_schema=False)
def prometheus_metrics():
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


@app.get("/health/live")
async def live():
    return {"status": "ok"}


@app.get("/health/ready")
async def ready(request: Request):
    try:
        async with asyncio.timeout(1):
            async with request.app.state.db_pool.acquire(
                timeout=settings.DB_ACQUIRE_TIMEOUT_S
            ) as conn:
                if await conn.fetchval("select 1", timeout=0.5) != 1:
                    raise ConnectionError
    except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError):
        return JSONResponse({"status": "unavailable", "dependency": "postgres"}, status_code=503)
    try:
        async with asyncio.timeout(0.3):
            if not await request.app.state.cache.ping():
                raise ConnectionError
    except (RedisError, OSError, TimeoutError):
        return {"status": "degraded", "dependency": "redis"}
    return {"status": "ok"}


@app.exception_handler(RequestValidationError)
async def validation_error_handler(request: Request, exc: RequestValidationError):
    return JSONResponse(status_code=400, content={"detail": jsonable_encoder(exc.errors())})


@app.exception_handler(ModelBusy)
async def busy(request: Request, exc: ModelBusy):
    return JSONResponse(
        {"detail": "model busy, retry later or use /async_predict"},
        status_code=503,
        headers={"Retry-After": "1"},
    )


@app.exception_handler(ModelError)
async def model_error(request: Request, exc: ModelError):
    return JSONResponse({"detail": f"{exc}, try /async_predict"}, status_code=503)


async def unavailable(request: Request, exc: Exception):
    logger.warning("database unavailable: %s", exc)
    return JSONResponse({"detail": "database unavailable"}, status_code=503)


for error in transient_db_errors:
    app.add_exception_handler(error, unavailable)
