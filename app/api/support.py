import json
import logging
import uuid
from typing import Any

import httpx
from fastapi import APIRouter, Depends
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.database import get_db
from app.core.errors import AppError
from app.core.models import Order, OrderStatusEvent, Rider, RiderOffer
from app.core.redis_client import get_redis, rider_pos_key
from app.core.schemas import (
    DelayClassificationResponse,
    SupportAskRequest,
    SupportAskResponse,
)
from app.core.security import AuthUser, get_current_user
from app.domain.delay_classifier import classify_order_delay
from app.domain.eta import compute_order_eta_seconds

logger = logging.getLogger("tomato.support")
router = APIRouter(prefix="/api/support", tags=["support"])


async def _tool_get_order_snapshot(db: AsyncSession, order_id: uuid.UUID) -> dict[str, Any]:
    order = await db.scalar(select(Order).where(Order.id == order_id))
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
    return {
        "id": str(order.id),
        "customer_id": str(order.customer_id),
        "restaurant_id": str(order.restaurant_id),
        "rider_id": str(order.rider_id) if order.rider_id else None,
        "status": order.status,
        "payment_status": order.payment_status,
        "total": float(order.total),
        "eta_seconds": order.eta_seconds,
        "restaurant_lat": order.restaurant_lat,
        "restaurant_lng": order.restaurant_lng,
        "delivery_lat": order.delivery_lat,
        "delivery_lng": order.delivery_lng,
        "placed_at": order.placed_at,
        "accepted_at": order.accepted_at,
        "ready_at": order.ready_at,
        "picked_up_at": order.picked_up_at,
        "delivered_at": order.delivered_at,
        "cancelled_at": order.cancelled_at,
    }


async def _tool_get_rider_location_and_eta(
    db: AsyncSession, order_snap: dict[str, Any]
) -> dict[str, Any]:
    rider_id_str = order_snap.get("rider_id")
    if not rider_id_str:
        return {"assigned": False, "rider_id": None, "location": None, "eta_seconds": order_snap["eta_seconds"]}

    settings = get_settings()
    redis = get_redis()
    lat: float | None = None
    lng: float | None = None
    source = "none"

    try:
        pos = await redis.hgetall(rider_pos_key(rider_id_str))
        if pos and "lat" in pos and "lng" in pos:
            lat, lng = float(pos["lat"]), float(pos["lng"])
            source = "redis_live"
    except Exception:
        pass

    rider = await db.scalar(select(Rider).where(Rider.id == uuid.UUID(rider_id_str)))
    if (lat is None or lng is None) and rider is not None and rider.lat is not None and rider.lng is not None:
        lat, lng = rider.lat, rider.lng
        source = "db_last_known"

    eta = compute_order_eta_seconds(
        status=order_snap["status"],
        restaurant_lat=order_snap["restaurant_lat"],
        restaurant_lng=order_snap["restaurant_lng"],
        delivery_lat=order_snap["delivery_lat"],
        delivery_lng=order_snap["delivery_lng"],
        rider_lat=lat,
        rider_lng=lng,
        speed_kmh=settings.average_city_speed_kmh,
    )
    return {
        "assigned": True,
        "rider_id": rider_id_str,
        "is_online": rider.is_online if rider else None,
        "location": {"lat": lat, "lng": lng} if lat is not None and lng is not None else None,
        "location_source": source,
        "eta_seconds": eta,
    }


async def _tool_get_dispatch_history(db: AsyncSession, order_id: uuid.UUID) -> dict[str, Any]:
    offers = (
        await db.scalars(
            select(RiderOffer)
            .where(RiderOffer.order_id == order_id)
            .order_by(RiderOffer.created_at.asc())
        )
    ).all()
    events = (
        await db.scalars(
            select(OrderStatusEvent)
            .where(OrderStatusEvent.order_id == order_id)
            .order_by(OrderStatusEvent.created_at.asc())
        )
    ).all()
    return {
        "offers": [
            {
                "offer_id": str(o.id),
                "rider_id": str(o.rider_id),
                "status": o.status,
                "created_at": o.created_at.isoformat() if o.created_at else None,
                "expires_at": o.expires_at.isoformat() if o.expires_at else None,
            }
            for o in offers
        ],
        "status_events": [
            {
                "from": e.from_status,
                "to": e.to_status,
                "actor_role": e.actor_role,
                "created_at": e.created_at.isoformat() if e.created_at else None,
            }
            for e in events
        ],
    }


def _build_deterministic_answer(
    question: str,
    order_snap: dict[str, Any],
    rider_info: dict[str, Any],
    delay_code: str,
    delay_reason: str,
) -> str:
    status = order_snap["status"]
    payment_status = order_snap["payment_status"]
    eta = rider_info.get("eta_seconds")
    parts = [
        f"Order {order_snap['id']} is currently in status '{status}' (payment: '{payment_status}')."
    ]
    if rider_info.get("assigned"):
        loc = rider_info.get("location")
        if loc:
            parts.append(
                f"Rider {rider_info['rider_id']} is assigned at ({loc['lat']:.5f}, {loc['lng']:.5f})."
            )
        else:
            parts.append(f"Rider {rider_info['rider_id']} is assigned; live coordinates are not yet available.")
    else:
        parts.append("No rider is currently assigned.")

    if eta is not None and status not in ("DELIVERED", "CANCELLED"):
        minutes = max(1, round(eta / 60))
        parts.append(f"Current estimated ETA: {eta} seconds (~{minutes} min).")

    parts.append(f"Delay classification: {delay_code} — {delay_reason}")
    return " ".join(parts)


async def _call_gemini_grounded(
    question: str,
    context_snapshot: dict[str, Any],
    api_key: str,
    model: str,
) -> str | None:
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
    prompt = (
        "You are Tomato Live customer support. Answer the user's question strictly using ONLY "
        "the verified JSON tool data below. Never invent or guess any status, location, or ETA. "
        "Be concise and accurate.\n\n"
        f"VERIFIED_TOOL_DATA:\n{json.dumps(context_snapshot, default=str)}\n\n"
        f"USER_QUESTION: {question}"
    )
    body = {"contents": [{"parts": [{"text": prompt}]}]}
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(url, params={"key": api_key}, json=body)
            if resp.status_code != 200:
                logger.warning("Gemini API returned status %s", resp.status_code)
                return None
            data = resp.json()
            candidates = data.get("candidates") or []
            if candidates:
                parts = candidates[0].get("content", {}).get("parts") or []
                text = "".join(p.get("text", "") for p in parts).strip()
                if text:
                    return text
    except Exception:
        logger.warning("Gemini API call failed; falling back to deterministic answer", exc_info=True)
    return None


@router.post("/ask", response_model=SupportAskResponse)
async def ask_support(
    payload: SupportAskRequest,
    user: AuthUser = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> SupportAskResponse:
    if user.role not in ("customer", "admin"):
        raise AppError(403, "FORBIDDEN", "Only customers or admins can use support chat")

    order_snap = await _tool_get_order_snapshot(db, payload.order_id)
    if user.role == "customer" and str(user.id) != order_snap["customer_id"]:
        raise AppError(403, "FORBIDDEN", "You can only ask about your own orders")

    rider_info = await _tool_get_rider_location_and_eta(db, order_snap)
    dispatch_hist = await _tool_get_dispatch_history(db, payload.order_id)
    classification = classify_order_delay(order_snap, dispatch_hist["offers"])

    tool_calls = [
        {"tool": "get_order_snapshot", "args": {"order_id": str(payload.order_id)}},
        {"tool": "get_rider_location_and_eta", "args": {"order_id": str(payload.order_id)}},
        {"tool": "get_dispatch_history", "args": {"order_id": str(payload.order_id)}},
        {"tool": "classify_order_delay", "result": {"code": classification.code}},
    ]

    serializable_order = {
        k: (v.isoformat() if hasattr(v, "isoformat") else v)
        for k, v in order_snap.items()
    }
    data_snapshot = {
        "order": serializable_order,
        "rider": rider_info,
        "dispatch_history": dispatch_hist,
        "delay_classification": {
            "code": classification.code,
            "reason": classification.reason,
            "elapsed_seconds": classification.elapsed_seconds,
        },
    }

    settings = get_settings()
    answer: str | None = None
    provider = "deterministic"
    if settings.gemini_api_key:
        answer = await _call_gemini_grounded(
            payload.question, data_snapshot, settings.gemini_api_key, settings.gemini_model
        )
        if answer:
            provider = "gemini"

    if not answer:
        answer = _build_deterministic_answer(
            payload.question,
            serializable_order,
            rider_info,
            classification.code,
            classification.reason,
        )

    return SupportAskResponse(
        order_id=payload.order_id,
        answer=answer,
        delay_classification=DelayClassificationResponse(
            code=classification.code,
            reason=classification.reason,
            elapsed_seconds=classification.elapsed_seconds,
        ),
        data_snapshot=data_snapshot,
        tool_calls=tool_calls,
        provider=provider,
    )
