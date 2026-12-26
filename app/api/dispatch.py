import json

from fastapi import APIRouter, Depends
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.database import get_db
from app.core.models import Order, Rider
from app.core.redis_client import DISPATCH_SURGE_KEY, get_redis
from app.domain.batching_surge import compute_surge_state

router = APIRouter(prefix="/api/dispatch", tags=["dispatch"])


@router.get("/metrics")
async def dispatch_metrics(db: AsyncSession = Depends(get_db)) -> dict:
    """Live surge multiplier, demand/supply ratio, active batching stats, and rate limit config."""
    settings = get_settings()

    unassigned_ready = int(
        (
            await db.scalar(
                select(func.count(Order.id)).where(
                    Order.status == "READY",
                    Order.rider_id.is_(None),
                )
            )
        )
        or 0
    )
    free_riders = int(
        (
            await db.scalar(
                select(func.count(Rider.id)).where(
                    Rider.is_online.is_(True),
                    Rider.active_order_count < Rider.capacity,
                )
            )
        )
        or 0
    )
    batched_riders = int(
        (
            await db.scalar(
                select(func.count(Rider.id)).where(
                    Rider.active_order_count >= 2,
                )
            )
        )
        or 0
    )

    surge = compute_surge_state(
        unassigned_ready,
        free_riders,
        surge_enabled=settings.surge_enabled,
        max_multiplier=settings.surge_max_multiplier,
    )

    last_snapshot = None
    try:
        raw = await get_redis().get(DISPATCH_SURGE_KEY)
        if raw:
            last_snapshot = json.loads(raw)
    except Exception:
        pass

    return {
        "demand_unassigned_ready": unassigned_ready,
        "supply_free_riders": free_riders,
        "surge": {
            "enabled": settings.surge_enabled,
            "level": surge.level,
            "multiplier": surge.multiplier,
            "demand_supply_ratio": surge.ratio,
            "last_dispatch_snapshot": last_snapshot,
        },
        "batching": {
            "enabled": settings.batching_enabled,
            "max_orders_per_route": settings.batch_max_orders,
            "pickup_radius_km": settings.batch_pickup_radius_km,
            "max_detour_km": settings.batch_max_detour_km,
            "active_batched_riders": batched_riders,
        },
        "rate_limit": {
            "enabled": settings.rate_limit_enabled,
            "requests": settings.rate_limit_requests,
            "window_seconds": settings.rate_limit_window_seconds,
        },
    }
