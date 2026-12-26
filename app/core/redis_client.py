import redis.asyncio as aioredis

from app.core.config import get_settings

# Redis key constants
RIDERS_GEO_KEY = "riders:geo"
RIDERS_LAST_SEEN_KEY = "riders:last_seen"
DISPATCH_QUEUE_KEY = "dispatch:queue"
DISPATCH_RETRY_KEY = "dispatch:retry"
DISPATCH_SURGE_KEY = "dispatch:surge:latest"


def rider_heartbeat_key(rider_id: str) -> str:
    return f"riders:heartbeat:{rider_id}"


def rider_pos_key(rider_id: str) -> str:
    return f"riders:pos:{rider_id}"


def rider_active_orders_key(rider_id: str) -> str:
    return f"rider:active_orders:{rider_id}"


def order_events_channel(order_id: str) -> str:
    return f"order:events:{order_id}"


def rider_offers_channel(rider_id: str) -> str:
    return f"rider:offers:{rider_id}"


def dispatch_lock_key(order_id: str) -> str:
    return f"lock:dispatch:{order_id}"


_redis_client: aioredis.Redis | None = None


def get_redis() -> aioredis.Redis:
    global _redis_client
    if _redis_client is None:
        settings = get_settings()
        _redis_client = aioredis.from_url(
            settings.redis_url,
            decode_responses=True,
            max_connections=100,
        )
    return _redis_client


async def close_redis() -> None:
    global _redis_client
    if _redis_client is not None:
        await _redis_client.aclose()
        _redis_client = None
