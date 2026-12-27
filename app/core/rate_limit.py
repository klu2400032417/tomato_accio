import logging
import time
import uuid

from fastapi import Request
from starlette.middleware.base import BaseHTTPMiddleware

from app.core.config import get_settings
from app.core.errors import error_response
from app.core.redis_client import get_redis

logger = logging.getLogger("tomato.ratelimit")

_EXEMPT_PATHS = {"/health", "/docs", "/openapi.json", "/redoc"}


class RateLimitMiddleware(BaseHTTPMiddleware):
    """Redis sliding-window rate limiter per client IP or auth token hash."""

    async def dispatch(self, request: Request, call_next):
        settings = get_settings()
        if not settings.rate_limit_enabled or request.url.path in _EXEMPT_PATHS:
            return await call_next(request)

        # Skip webhook replay/signature checks from generic IP limit interference? Still limit lightly.
        limit = settings.rate_limit_requests
        window = settings.rate_limit_window_seconds
        client_host = request.client.host if request.client else "unknown"
        auth = request.headers.get("Authorization", "")
        identifier = f"{client_host}:{hash(auth) & 0xFFFFFFFF}" if auth else client_host
        key = f"rl:sw:{identifier}"

        now_ms = int(time.time() * 1000)
        window_start_ms = now_ms - window * 1000
        member = f"{now_ms}:{uuid.uuid4().hex[:8]}"

        try:
            redis = get_redis()
            pipe = redis.pipeline(transaction=True)
            pipe.zremrangebyscore(key, 0, window_start_ms)
            pipe.zadd(key, {member: now_ms})
            pipe.zcard(key)
            pipe.expire(key, window + 1)
            results = await pipe.execute()
            count = int(results[2])
            remaining = max(0, limit - count)
            if count > limit:
                resp = error_response(
                    429,
                    "RATE_LIMIT_EXCEEDED",
                    f"Rate limit exceeded: max {limit} requests per {window}s",
                    {"limit": limit, "window_seconds": window},
                )
                resp.headers["X-RateLimit-Limit"] = str(limit)
                resp.headers["X-RateLimit-Remaining"] = "0"
                resp.headers["Retry-After"] = str(window)
                return resp
            response = await call_next(request)
            response.headers["X-RateLimit-Limit"] = str(limit)
            response.headers["X-RateLimit-Remaining"] = str(remaining)
            return response
        except Exception:
            # Fail open if Redis is temporarily unavailable
            logger.warning("Rate limiter skipped due to Redis error", exc_info=True)

        return await call_next(request)
