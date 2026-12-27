import uuid
from decimal import Decimal
from typing import Any

from fastapi import APIRouter, Depends, Header, Response, status
from fastapi.responses import StreamingResponse
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.database import get_db
from app.core.errors import AppError
from app.core.models import (
    Order,
    OrderIdempotencyKey,
    OrderStatusEvent,
    Restaurant,
    Rider,
    RiderOffer,
    User,
)
from app.core.redis_client import (
    DISPATCH_QUEUE_KEY,
    get_redis,
    rider_active_orders_key,
    rider_pos_key,
)
from app.core.schemas import (
    CreateOrderRequest,
    OrderResponse,
    UpdateOrderStatusRequest,
)
from app.core.security import AuthUser, get_current_user, get_current_user_sse
from app.domain.eta import compute_order_eta_seconds
from app.domain.order_state_machine import validate_transition
from app.realtime.sse_hub import publish_order_event, stream_order_events

router = APIRouter(prefix="/api/orders", tags=["orders"])


def serialize_order(order: Order) -> dict[str, Any]:
    return {
        "id": str(order.id),
        "customer_id": str(order.customer_id),
        "restaurant_id": str(order.restaurant_id),
        "rider_id": str(order.rider_id) if order.rider_id else None,
        "status": order.status,
        "payment_status": order.payment_status,
        "total": float(order.total),
        "items": order.items or [],
        "restaurant_lat": order.restaurant_lat,
        "restaurant_lng": order.restaurant_lng,
        "delivery_lat": order.delivery_lat,
        "delivery_lng": order.delivery_lng,
        "eta_seconds": order.eta_seconds,
        "placed_at": order.placed_at.isoformat() if order.placed_at else None,
        "accepted_at": order.accepted_at.isoformat() if order.accepted_at else None,
        "ready_at": order.ready_at.isoformat() if order.ready_at else None,
        "picked_up_at": order.picked_up_at.isoformat() if order.picked_up_at else None,
        "delivered_at": order.delivered_at.isoformat() if order.delivered_at else None,
        "cancelled_at": order.cancelled_at.isoformat() if order.cancelled_at else None,
        "created_at": order.created_at.isoformat() if order.created_at else None,
        "updated_at": order.updated_at.isoformat() if order.updated_at else None,
    }


def _assert_order_view_permission(order: Order, user: AuthUser) -> None:
    if user.role == "admin":
        return
    if user.role == "customer" and order.customer_id == user.id:
        return
    if user.role == "restaurant" and order.restaurant_id == user.id:
        return
    if user.role == "rider" and order.rider_id == user.id:
        return
    raise AppError(403, "FORBIDDEN", "You are not authorized to access this order")


async def _get_rider_live_pos(rider_id: uuid.UUID | None) -> tuple[float | None, float | None]:
    if rider_id is None:
        return None, None
    try:
        redis = get_redis()
        pos = await redis.hgetall(rider_pos_key(str(rider_id)))
        if pos and "lat" in pos and "lng" in pos:
            return float(pos["lat"]), float(pos["lng"])
    except Exception:
        pass
    return None, None


@router.post("", response_model=OrderResponse, status_code=status.HTTP_201_CREATED)
async def create_order(
    payload: CreateOrderRequest,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    user: AuthUser = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> OrderResponse:
    if user.role not in ("customer", "admin"):
        raise AppError(403, "FORBIDDEN", "Only customers or admins can place orders")

    if not idempotency_key or not idempotency_key.strip():
        raise AppError(
            400,
            "MISSING_IDEMPOTENCY_KEY",
            "Idempotency-Key header is required",
        )
    idem_key = idempotency_key.strip()
    customer_id = payload.customer_id if (user.role == "admin" and payload.customer_id) else user.id

    # Fast path: check if key already exists for this customer
    existing = await db.scalar(
        select(Order)
        .join(OrderIdempotencyKey, OrderIdempotencyKey.order_id == Order.id)
        .where(
            OrderIdempotencyKey.customer_id == customer_id,
            OrderIdempotencyKey.idempotency_key == idem_key,
        )
    )
    if existing is not None:
        response.status_code = status.HTTP_200_OK
        return OrderResponse.model_validate(existing)

    # Ensure customer exists (relevant if admin specifies customer_id)
    if customer_id != user.id:
        customer = await db.scalar(select(User).where(User.id == customer_id))
        if customer is None:
            raise AppError(404, "CUSTOMER_NOT_FOUND", "Customer not found")

    restaurant = await db.scalar(select(Restaurant).where(Restaurant.id == payload.restaurant_id))
    if restaurant is None:
        raise AppError(404, "RESTAURANT_NOT_FOUND", "Restaurant not found")

    if payload.total is not None:
        total_decimal = Decimal(str(round(payload.total, 2)))
    elif payload.items:
        computed = sum(item.price * item.quantity for item in payload.items)
        total_decimal = Decimal(str(round(computed, 2)))
    else:
        raise AppError(
            422,
            "VALIDATION_ERROR",
            "Either 'total' or non-empty 'items' must be provided",
        )

    delivery_lat = payload.delivery_lat if payload.delivery_lat is not None else restaurant.lat + 0.01
    delivery_lng = payload.delivery_lng if payload.delivery_lng is not None else restaurant.lng + 0.01
    settings = get_settings()
    initial_eta = compute_order_eta_seconds(
        status="PLACED",
        restaurant_lat=restaurant.lat,
        restaurant_lng=restaurant.lng,
        delivery_lat=delivery_lat,
        delivery_lng=delivery_lng,
        speed_kmh=settings.average_city_speed_kmh,
    )

    order = Order(
        id=uuid.uuid4(),
        customer_id=customer_id,
        restaurant_id=restaurant.id,
        rider_id=None,
        status="PLACED",
        payment_status="PENDING",
        total=total_decimal,
        items=[item.model_dump() for item in payload.items],
        restaurant_lat=restaurant.lat,
        restaurant_lng=restaurant.lng,
        delivery_lat=delivery_lat,
        delivery_lng=delivery_lng,
        eta_seconds=initial_eta,
    )
    idem_record = OrderIdempotencyKey(
        customer_id=customer_id,
        idempotency_key=idem_key,
        order_id=order.id,
    )
    event = OrderStatusEvent(
        order_id=order.id,
        from_status=None,
        to_status="PLACED",
        actor_id=user.id,
        actor_role=user.role,
    )

    db.add(order)
    await db.flush()
    db.add(idem_record)
    db.add(event)

    try:
        await db.commit()
        await db.refresh(order)
    except IntegrityError:
        await db.rollback()
        # Concurrent replay with the same idempotency key -> return original order
        existing = await db.scalar(
            select(Order)
            .join(OrderIdempotencyKey, OrderIdempotencyKey.order_id == Order.id)
            .where(
                OrderIdempotencyKey.customer_id == customer_id,
                OrderIdempotencyKey.idempotency_key == idem_key,
            )
        )
        if existing is not None:
            response.status_code = status.HTTP_200_OK
            return OrderResponse.model_validate(existing)
        raise AppError(409, "CONFLICT", "Could not create order due to a conflict")

    return OrderResponse.model_validate(order)


@router.get("/{order_id}", response_model=OrderResponse)
async def get_order(
    order_id: uuid.UUID,
    user: AuthUser = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> OrderResponse:
    order = await db.scalar(select(Order).where(Order.id == order_id))
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
    _assert_order_view_permission(order, user)
    return OrderResponse.model_validate(order)


@router.post("/{order_id}/status", response_model=OrderResponse)
async def update_order_status(
    order_id: uuid.UUID,
    payload: UpdateOrderStatusRequest,
    user: AuthUser = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> OrderResponse:
    target = payload.status
    settings = get_settings()

    # Lock order row first (consistent lock ordering: orders -> rider_offers -> riders)
    order = await db.scalar(select(Order).where(Order.id == order_id).with_for_update())
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")

    # Resource ownership check before/alongside role check
    if user.role == "restaurant" and order.restaurant_id != user.id:
        raise AppError(403, "FORBIDDEN", "Order does not belong to this restaurant")
    if user.role == "customer" and order.customer_id != user.id:
        raise AppError(403, "FORBIDDEN", "Order does not belong to this customer")
    if user.role == "rider" and order.rider_id != user.id:
        raise AppError(403, "FORBIDDEN", "Order is not assigned to this rider")

    validate_transition(order.status, target, user.role, order.payment_status)

    prev_status = order.status
    order.status = target
    assigned_rider_id = order.rider_id
    should_release_rider = False

    if target == "ACCEPTED":
        order.accepted_at = func.now()  # type: ignore[assignment]
    elif target == "READY":
        order.ready_at = func.now()  # type: ignore[assignment]
    elif target == "PICKED_UP":
        order.picked_up_at = func.now()  # type: ignore[assignment]
    elif target == "DELIVERED":
        order.delivered_at = func.now()  # type: ignore[assignment]
        should_release_rider = assigned_rider_id is not None
    elif target == "CANCELLED":
        order.cancelled_at = func.now()  # type: ignore[assignment]
        should_release_rider = assigned_rider_id is not None
        # Expire any pending offers for cancelled orders
        await db.execute(
            update(RiderOffer)
            .where(RiderOffer.order_id == order.id, RiderOffer.status == "PENDING")
            .values(status="EXPIRED", responded_at=func.now())
        )

    if should_release_rider and assigned_rider_id is not None:
        rider = await db.scalar(
            select(Rider).where(Rider.id == assigned_rider_id).with_for_update()
        )
        if rider is not None and rider.active_order_count > 0:
            rider.active_order_count -= 1

    rider_lat, rider_lng = await _get_rider_live_pos(assigned_rider_id)
    order.eta_seconds = compute_order_eta_seconds(
        status=target,
        restaurant_lat=order.restaurant_lat,
        restaurant_lng=order.restaurant_lng,
        delivery_lat=order.delivery_lat,
        delivery_lng=order.delivery_lng,
        rider_lat=rider_lat,
        rider_lng=rider_lng,
        speed_kmh=settings.average_city_speed_kmh,
    )

    db.add(
        OrderStatusEvent(
            order_id=order.id,
            from_status=prev_status,
            to_status=target,
            actor_id=user.id,
            actor_role=user.role,
            note=payload.reason,
        )
    )

    await db.commit()
    await db.refresh(order)

    # Post-commit Redis side effects (never run dispatch inside the HTTP handler!)
    redis = get_redis()
    if target == "READY":
        await redis.rpush(DISPATCH_QUEUE_KEY, str(order.id))
    if should_release_rider and assigned_rider_id is not None:
        await redis.srem(rider_active_orders_key(str(assigned_rider_id)), str(order.id))

    await publish_order_event(
        str(order.id),
        "status",
        {
            "status": order.status,
            "previous_status": prev_status,
            "payment_status": order.payment_status,
            "rider_id": str(order.rider_id) if order.rider_id else None,
            "eta_seconds": order.eta_seconds,
            "rider_lat": rider_lat,
            "rider_lng": rider_lng,
        },
    )

    return OrderResponse.model_validate(order)


@router.get("/{order_id}/track")
async def track_order_sse(
    order_id: uuid.UUID,
    user: AuthUser = Depends(get_current_user_sse),
    db: AsyncSession = Depends(get_db),
) -> StreamingResponse:
    order = await db.scalar(select(Order).where(Order.id == order_id))
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
    _assert_order_view_permission(order, user)

    rider_lat, rider_lng = await _get_rider_live_pos(order.rider_id)
    if rider_lat is None and order.rider_id is not None:
        rider = await db.scalar(select(Rider).where(Rider.id == order.rider_id))
        if rider is not None:
            rider_lat, rider_lng = rider.lat, rider.lng

    snapshot = {
        "event": "snapshot",
        "order": serialize_order(order),
        "rider_location": (
            {"lat": rider_lat, "lng": rider_lng}
            if rider_lat is not None and rider_lng is not None
            else None
        ),
        "eta_seconds": order.eta_seconds,
    }

    return StreamingResponse(
        stream_order_events(str(order.id), snapshot),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
