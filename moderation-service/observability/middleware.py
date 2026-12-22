import logging
from time import perf_counter

from starlette.datastructures import Headers, MutableHeaders
from starlette.responses import JSONResponse

from observability import metrics
from observability.tracing import trace

logger = logging.getLogger(__name__)
excluded = {"/metrics", "/health/live", "/health/ready"}
methods = {"GET", "HEAD", "OPTIONS", "POST", "PUT", "DELETE", "PATCH", "TRACE", "CONNECT"}


class RequestMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)

        method = scope["method"] if scope["method"] in methods else "OTHER"
        track = scope["path"] not in excluded
        started = perf_counter()
        status = None
        elapsed = None

        async def send_response(message):
            nonlocal status, elapsed
            if message["type"] == "http.response.start":
                status = message["status"]
                MutableHeaders(scope=message)["X-Request-ID"] = request_id
            await send(message)
            if message["type"] == "http.response.body" and not message.get("more_body"):
                elapsed = perf_counter() - started

        with trace(Headers(scope=scope).get("x-request-id")) as request_id:
            if track:
                metrics.in_flight.inc()
            try:
                await self.app(scope, receive, send_response)
            except Exception:
                logger.exception("request failed")
                if status is not None:
                    raise
                response = JSONResponse({"detail": "internal server error"}, status_code=500)
                await response(scope, receive, send_response)
            finally:
                if track:
                    path = getattr(scope.get("route"), "path", "unmatched")
                    metrics.in_flight.dec()
                    metrics.requests.labels(method, path, str(status or 500)).inc()
                    metrics.duration.labels(method, path).observe(
                        elapsed or perf_counter() - started
                    )
                    logger.info("%s %s %s", method, path, status or 500)
