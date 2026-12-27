import json
import uuid

from fastapi import APIRouter, Depends, Request
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.database import get_db
from app.core.errors import AppError
from app.core.hmac_utils import verify_webhook_signature
from app.core.models import Order, WebhookEvent
from app.realtime.sse_hub import publish_order_event

router = APIRouter(prefix="/api/payments", tags=["payments"])


@router.post("/webhook")
async def payment_webhook(
    request: Request,
    db: AsyncSession = Depends(get_db),
) -> dict:
    settings = get_settings()
    raw_body = await request.body()
    sig_header = request.headers.get("X-Signature")

    is_valid, reason = verify_webhook_signature(
        secret=settings.payment_webhook_secret,
        header=sig_header,
        raw_body=raw_body,
        max_skew_seconds=settings.webhook_max_skew_seconds,
    )
    if not is_valid:
        raise AppError(401, reason, f"Webhook signature verification failed: {reason}")

    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise AppError(400, "INVALID_WEBHOOK_PAYLOAD", "Webhook body must be valid JSON")

    if not isinstance(payload, dict):
        raise AppError(400, "INVALID_WEBHOOK_PAYLOAD", "Webhook body must be a JSON object")

    event_id = payload.get("id")
    event_type = payload.get("type")
    data = payload.get("data") or {}
    if not event_id or not isinstance(event_id, str):
        raise AppError(400, "INVALID_WEBHOOK_PAYLOAD", "Missing or invalid webhook 'id'")
    if not event_type or not isinstance(event_type, str):
        raise AppError(400, "INVALID_WEBHOOK_PAYLOAD", "Missing or invalid webhook 'type'")

    order_id_raw = data.get("order_id") if isinstance(data, dict) else None
    order_uuid: uuid.UUID | None = None
    if order_id_raw:
        try:
            order_uuid = uuid.UUID(str(order_id_raw))
        except ValueError:
            raise AppError(400, "INVALID_WEBHOOK_PAYLOAD", "Invalid 'data.order_id' UUID")

    # Idempotency check via UNIQUE PK on webhook_events.id
    event_row = WebhookEvent(
        id=event_id,
        event_type=event_type,
        order_id=order_uuid,
        payload=payload,
    )
    db.add(event_row)
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        return {"status": "duplicate", "event_id": event_id}

    updated_payment_status: str | None = None
    if order_uuid is not None and event_type in ("payment.succeeded", "payment.failed"):
        order = await db.scalar(
            select(Order).where(Order.id == order_uuid).with_for_update()
        )
        if order is None:
            await db.rollback()
            raise AppError(404, "ORDER_NOT_FOUND", f"Order {order_uuid} not found")
        if event_type == "payment.succeeded":
            order.payment_status = "SUCCEEDED"
            updated_payment_status = "SUCCEEDED"
        elif event_type == "payment.failed" and order.payment_status == "PENDING":
            order.payment_status = "FAILED"
            updated_payment_status = "FAILED"

    await db.commit()

    if order_uuid is not None and updated_payment_status is not None:
        await publish_order_event(
            str(order_uuid),
            "payment",
            {"payment_status": updated_payment_status},
        )

    return {
        "status": "processed",
        "event_id": event_id,
        "type": event_type,
        "order_id": str(order_uuid) if order_uuid else None,
        "payment_status": updated_payment_status,
    }
