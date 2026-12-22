import asyncio
import fcntl
from datetime import datetime, timezone

import asyncpg

from clients.postgres import get_database_url, transient_db_errors
from observability.tracing import trace, trace_id
from services.audit import append_json_line
from settings import logs_dir


async def read_metrics() -> dict:
    connection = await asyncpg.connect(get_database_url(), timeout=5, command_timeout=5)
    try:
        row = await connection.fetchrow(
            """
            with pending as (
                select
                    count(*) as pending_count
                    , extract(epoch from now() - min(created_at))::double precision as oldest_pending_seconds
                from moderation_results
                where 1=1
                    and status = 'pending'
            )
            , unpublished as (
                select
                    count(*) as unpublished_count
                    , extract(epoch from now() - min(created_at))::double precision as oldest_unpublished_seconds
                from outbox
                where 1=1
                    and published_at is null
            )
            , failed as (
                select count(*) as failed_last_hour
                from moderation_results
                where 1=1
                    and status = 'failed'
                    and processed_at >= now() - interval '1 hour'
            )
            select
                p.pending_count
                , p.oldest_pending_seconds
                , u.unpublished_count
                , u.oldest_unpublished_seconds
                , f.failed_last_hour
                , coalesce(p.oldest_pending_seconds > 600, false) as alert
            from pending p
                cross join unpublished u
                cross join failed f
            ;
            """
        )
        return dict(row)
    finally:
        await connection.close()


def main() -> None:
    logs_dir.mkdir(parents=True, exist_ok=True)
    with (logs_dir / "moderation_monitor.lock").open("a") as lock_file:
        try:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return

        record = {
            "trace_id": trace_id.get(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "ok": True,
        }
        try:
            record.update(asyncio.run(read_metrics()))
        except (asyncpg.PostgresError, *transient_db_errors) as error:
            record.update(ok=False, error=str(error) or type(error).__name__)
        append_json_line(logs_dir / "moderation_monitor.log", record)


if __name__ == "__main__":
    with trace(None):
        main()
