import asyncio
import json
import logging
from collections.abc import AsyncGenerator
from datetime import datetime, timezone
from typing import Any

from app.core.redis_client import get_redis, order_events_channel

logger = logging.getLogger("tomato.realtime")


async def publish_order_event(
    order_id: str,
    event_type: str,
    payload: dict[str, Any],
) -> None:
    """Publish a structured event to Redis Pub/Sub for SSE subscribers."""
    message = {
        "event": event_type,
        "order_id": str(order_id),
        "ts": datetime.now(timezone.utc).isoformat(),
        **payload,
    }
    try:
        redis = get_redis()
        await redis.publish(order_events_channel(str(order_id)), json.dumps(message, default=str))
    except Exception:
        logger.warning("Failed to publish SSE event for order %s", order_id, exc_info=True)


def format_sse(event: str, data: dict[str, Any]) -> str:
    return f"event: {event}\ndata: {json.dumps(data, default=str)}\n\n"


async def stream_order_events(
    order_id: str,
    initial_snapshot: dict[str, Any],
    keepalive_seconds: float = 15.0,
) -> AsyncGenerator[str, None]:
    """Yield initial snapshot immediately, then live Redis Pub/Sub updates + keep-alives."""
    redis = get_redis()
    pubsub = redis.pubsub()
    channel = order_events_channel(order_id)
    await pubsub.subscribe(channel)
    try:
        # Always emit initial snapshot immediately on connect
        yield format_sse("snapshot", initial_snapshot)

        last_keepalive = asyncio.get_running_loop().time()
        while True:
            message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if message is not None and message.get("type") == "message":
                raw = message.get("data")
                try:
                    data = json.loads(raw) if isinstance(raw, str) else raw
                    event_name = str(data.get("event", "update")) if isinstance(data, dict) else "update"
                    yield format_sse(event_name, data if isinstance(data, dict) else {"raw": data})
                except Exception:
                    logger.warning("Malformed pubsub payload on %s", channel)
                last_keepalive = asyncio.get_running_loop().time()
            else:
                now = asyncio.get_running_loop().time()
                if now - last_keepalive >= keepalive_seconds:
                    yield ": keep-alive\n\n"
                    last_keepalive = now
                await asyncio.sleep(0.05)
    except asyncio.CancelledError:
        raise
    finally:
        try:
            await pubsub.unsubscribe(channel)
            await pubsub.aclose()
        except Exception:
            pass
