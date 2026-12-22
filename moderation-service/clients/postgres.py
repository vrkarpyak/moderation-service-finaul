import asyncpg

import settings

transient_db_errors = (
    OSError,
    TimeoutError,
    asyncpg.PostgresConnectionError,
    asyncpg.CannotConnectNowError,
    asyncpg.TooManyConnectionsError,
    asyncpg.SerializationError,
    asyncpg.DeadlockDetectedError,
    asyncpg.QueryCanceledError,
)


def get_database_url() -> str:
    return settings.database_url()


def create_database_pool() -> asyncpg.Pool:
    return asyncpg.create_pool(
        get_database_url(),
        min_size=0,
        max_size=settings.DB_POOL_SIZE,
        timeout=5,
        command_timeout=15,
    )
