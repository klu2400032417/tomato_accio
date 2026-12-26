import time
import uuid

from fastapi import APIRouter, Depends
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.database import get_db
from app.core.errors import AppError
from app.core.models import Order, OrderStatusEvent, Rider, RiderOffer
from app.core.redis_client import (
    RIDERS_GEO_KEY,
    RIDERS_LAST_SEEN_KEY,
    get_redis,
    rider_active_orders_key,
    rider_heartbeat_key,
    rider_pos_key,
)
from app.core.schemas import (
    AcceptOfferResponse,
    ActiveOfferItem,
    LocationUpdateRequest,
    LocationUpdateResponse,
    RiderOffersResponse,
)
from app.core.security import AuthUser, get_current_user
from app.domain.eta import compute_order_eta_seconds
from app.realtime.sse_hub import publish_order_event

router = APIRouter(prefix="/api/riders", tags=["riders"])


def _assert_rider_access(rider_id: uuid.UUID, user: AuthUser) -> None:
    if user.role == "admin":
        return
    if user.role == "rider" and user.id == rider_id:
        return
    raise AppError(403, "FORBIDDEN", "Not authorized to act on behalf of this rider")


@router.post("/{rider_id}/location", response_model=LocationUpdateResponse)
async def update_location(
    rider_id: uuid.UUID,
    payload: LocationUpdateRequest,
    user: AuthUser = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> LocationUpdateResponse:
    _assert_rider_access(rider_id, user)
    settings = get_settings()
    redis = get_redis()
    now_ts = time.time()
    rider_id_str = str(rider_id)

    # Hot path: single pipelined Redis write (O(log N) GEOADD + heartbeat + pos hash)
    pipe = redis.pipeline(transaction=False)
    pipe.geoadd(RIDERS_GEO_KEY, (payload.lng, payload.lat, rider_id_str))
    pipe.set(
        rider_heartbeat_key(rider_id_str),
        f"{now_ts:.3f}",
        ex=settings.rider_heartbeat_ttl_seconds,
    )
    pipe.zadd(RIDERS_LAST_SEEN_KEY, {rider_id_str: now_ts})
    pipe.hset(
        rider_pos_key(rider_id_str),
        mapping={
            "lat": str(payload.lat),
            "lng": str(payload.lng),
            "ts": f"{now_ts:.3f}",
        },
    )
    await pipe.execute()

    # Throttled DB sync: mark online / refresh DB coords at most once per 30s per rider
    sync_flag_key = f"riders:db_synced:{rider_id_str}"
    should_sync_db = await redis.set(sync_flag_key, "1", nx=True, ex=30)
    if should_sync_db:
        await db.execute(
            update(Rider)
            .where(Rider.id == rider_id)
            .values(
                is_online=True,
                lat=payload.lat,
                lng=payload.lng,
                last_seen_at=func.now(),
            )
        )
        await db.commit()

    # Publish live location + recomputed ETA to every active order assigned to this rider
    active_order_ids = await redis.smembers(rider_active_orders_key(rider_id_str))
    published_count = 0

    if active_order_ids:
        uuids: list[uuid.UUID] = []
        for oid in active_order_ids:
            try:
                uuids.append(uuid.UUID(oid))
            except ValueError:
                continue
        if uuids:
            orders = (
                await db.scalars(
                    select(Order).where(
                        Order.id.in_(uuids),
                        Order.rider_id == rider_id,
                        Order.status.in_(("READY", "PICKED_UP")),
                    )
                )
            ).all()
            stale_ids = set(active_order_ids) - {str(o.id) for o in orders}
            if stale_ids:
                await redis.srem(rider_active_orders_key(rider_id_str), *stale_ids)

            for order in orders:
                eta = compute_order_eta_seconds(
                    status=order.status,
                    restaurant_lat=order.restaurant_lat,
                    restaurant_lng=order.restaurant_lng,
                    delivery_lat=order.delivery_lat,
                    delivery_lng=order.delivery_lng,
                    rider_lat=payload.lat,
                    rider_lng=payload.lng,
                    speed_kmh=settings.average_city_speed_kmh,
                )
                await publish_order_event(
                    str(order.id),
                    "location",
                    {
                        "rider_id": rider_id_str,
                        "status": order.status,
                        "rider_location": {"lat": payload.lat, "lng": payload.lng},
                        "eta_seconds": eta,
                    },
                )
                published_count += 1

    return LocationUpdateResponse(
        rider_id=rider_id,
        lat=payload.lat,
        lng=payload.lng,
        heartbeat_ttl_seconds=settings.rider_heartbeat_ttl_seconds,
        published_orders=published_count,
    )


@router.get("/{rider_id}/offers", response_model=RiderOffersResponse)
async def list_active_offers(
    rider_id: uuid.UUID,
    user: AuthUser = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> RiderOffersResponse:
    _assert_rider_access(rider_id, user)
    rows = (
        await db.execute(
            select(RiderOffer.id, RiderOffer.order_id)
            .where(
                RiderOffer.rider_id == rider_id,
                RiderOffer.status == "PENDING",
                RiderOffer.expires_at > func.now(),
            )
            .order_by(RiderOffer.created_at.asc())
        )
    ).all()
    return RiderOffersResponse(
        offers=[
            ActiveOfferItem(offer_id=str(row.id), order_id=str(row.order_id))
            for row in rows
        ]
    )


@router.post("/{rider_id}/offers/{offer_id}/accept", response_model=AcceptOfferResponse)
async def accept_offer(
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
    user: AuthUser = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> AcceptOfferResponse:
    _assert_rider_access(rider_id, user)
    settings = get_settings()

    # Step 0: non-locking lookup to establish deterministic lock order:
    #         orders -> rider_offers -> riders (prevents deadlocks)
    meta = (
        await db.execute(
            select(RiderOffer.order_id, RiderOffer.rider_id).where(RiderOffer.id == offer_id)
        )
    ).first()
    if meta is None:
        raise AppError(404, "OFFER_NOT_FOUND", "Offer not found")
    order_id, offer_rider_id = meta.order_id, meta.rider_id
    if offer_rider_id != rider_id:
        raise AppError(403, "FORBIDDEN", "Only the offered rider may accept this offer")

    # Step 1: Lock the order row
    order = await db.scalar(select(Order).where(Order.id == order_id).with_for_update())
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", "Order associated with offer not found")

    # Step 2: Lock the offer row
    offer = await db.scalar(
        select(RiderOffer).where(RiderOffer.id == offer_id).with_for_update()
    )
    if offer is None:
        raise AppError(404, "OFFER_NOT_FOUND", "Offer not found")

    # Step 3: Lock the rider row
    rider = await db.scalar(select(Rider).where(Rider.id == rider_id).with_for_update())
    if rider is None:
        raise AppError(404, "RIDER_NOT_FOUND", "Rider not found")

    # Enforce strict server-side offer timeout using PostgreSQL clock
    is_not_expired = await db.scalar(
        select(RiderOffer.expires_at > func.now()).where(RiderOffer.id == offer_id)
    )
    if offer.status == "EXPIRED":
        await db.rollback()
        raise AppError(409, "OFFER_EXPIRED", "Offer has expired")

    if offer.status == "PENDING" and not is_not_expired:
        offer.status = "EXPIRED"
        offer.responded_at = func.now()  # type: ignore[assignment]
        await db.commit()
        raise AppError(409, "OFFER_EXPIRED", "Offer has expired")

    if offer.status != "PENDING":
        current_offer_status = offer.status
        await db.rollback()
        raise AppError(
            409,
            "OFFER_NOT_AVAILABLE",
            f"Offer cannot be accepted because status is '{current_offer_status}'",
        )

    if order.rider_id is not None:
        await db.rollback()
        raise AppError(409, "ORDER_ALREADY_ASSIGNED", "Order has already been assigned to a rider")

    if order.status != "READY":
        current_order_status = order.status
        await db.rollback()
        raise AppError(
            409,
            "INVALID_ORDER_STATE",
            f"Order cannot be assigned while status is '{current_order_status}'",
        )

    if rider.active_order_count >= rider.capacity:
        active_count = rider.active_order_count
        cap = rider.capacity
        await db.rollback()
        raise AppError(
            409,
            "RIDER_AT_CAPACITY",
            "Rider has reached maximum concurrent order capacity",
            {"active_order_count": active_count, "capacity": cap},
        )

    # Atomic assignment within the same PostgreSQL transaction
    order.rider_id = rider.id
    offer.status = "ACCEPTED"
    offer.responded_at = func.now()  # type: ignore[assignment]
    rider.active_order_count += 1

    # Compute initial ETA with rider's current position
    redis = get_redis()
    pos = await redis.hgetall(rider_pos_key(str(rider.id)))
    rider_lat = float(pos["lat"]) if "lat" in pos else rider.lat
    rider_lng = float(pos["lng"]) if "lng" in pos else rider.lng
    order.eta_seconds = compute_order_eta_seconds(
        status=order.status,
        restaurant_lat=order.restaurant_lat,
        restaurant_lng=order.restaurant_lng,
        delivery_lat=order.delivery_lat,
        delivery_lng=order.delivery_lng,
        rider_lat=rider_lat,
        rider_lng=rider_lng,
        speed_kmh=settings.average_city_speed_kmh,
    )

    # Expire any other pending offers for this order
    await db.execute(
        update(RiderOffer)
        .where(
            RiderOffer.order_id == order.id,
            RiderOffer.id != offer.id,
            RiderOffer.status == "PENDING",
        )
        .values(status="EXPIRED", responded_at=func.now())
    )

    db.add(
        OrderStatusEvent(
            order_id=order.id,
            from_status=order.status,
            to_status=order.status,
            actor_id=rider.id,
            actor_role="rider",
            note=f"Rider {rider.id} accepted offer {offer.id}",
        )
    )

    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise AppError(409, "ORDER_ALREADY_ASSIGNED", "Order has already been assigned to a rider")

    # Post-commit Redis updates & realtime event
    await redis.sadd(rider_active_orders_key(str(rider.id)), str(order.id))
    await publish_order_event(
        str(order.id),
        "assignment",
        {
            "status": order.status,
            "rider_id": str(rider.id),
            "rider_location": (
                {"lat": rider_lat, "lng": rider_lng}
                if rider_lat is not None and rider_lng is not None
                else None
            ),
            "eta_seconds": order.eta_seconds,
        },
    )

    return AcceptOfferResponse(
        status="ACCEPTED",
        offer_id=offer.id,
        order_id=order.id,
        rider_id=rider.id,
        active_order_count=rider.active_order_count,
        capacity=rider.capacity,
        eta_seconds=order.eta_seconds,
        is_batched=rider.active_order_count >= 2,
    )
