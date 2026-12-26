from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any


@dataclass(frozen=True)
class DelayClassification:
    code: str
    reason: str
    elapsed_seconds: float | None = None


def _ensure_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def classify_order_delay(
    order: dict[str, Any],
    offers: list[dict[str, Any]],
    now: datetime | None = None,
    prep_threshold_seconds: float = 900.0,
    pickup_threshold_seconds: float = 300.0,
) -> DelayClassification:
    """Classify current order delay deterministically from grounded order & offer facts.

    Possible codes:
    - ON_TIME
    - PAYMENT_PENDING
    - PREP_DELAY
    - NO_RIDER_AVAILABLE
    - DISPATCH_TIMEOUT
    - TRAFFIC_OR_SLOW_RIDER
    """
    current = now or datetime.now(timezone.utc)
    status = str(order.get("status", ""))
    payment_status = str(order.get("payment_status", ""))
    rider_id = order.get("rider_id")

    if status == "DELIVERED":
        return DelayClassification("ON_TIME", "Order has already been delivered.", 0.0)
    if status == "CANCELLED":
        return DelayClassification("ON_TIME", "Order was cancelled.", 0.0)

    placed_at = _ensure_utc(order.get("placed_at"))
    accepted_at = _ensure_utc(order.get("accepted_at"))
    ready_at = _ensure_utc(order.get("ready_at"))
    picked_up_at = _ensure_utc(order.get("picked_up_at"))
    eta_seconds = order.get("eta_seconds")

    if status == "PLACED" and payment_status != "SUCCEEDED":
        elapsed = (current - placed_at).total_seconds() if placed_at else None
        return DelayClassification(
            "PAYMENT_PENDING",
            f"Waiting for payment confirmation (current payment_status={payment_status}).",
            round(elapsed, 1) if elapsed is not None else None,
        )

    if status == "PLACED":
        elapsed = (current - placed_at).total_seconds() if placed_at else 0.0
        if elapsed > 180.0:
            return DelayClassification(
                "PREP_DELAY",
                "Restaurant has not yet accepted the paid order.",
                round(elapsed, 1),
            )
        return DelayClassification(
            "ON_TIME",
            "Order is placed and awaiting restaurant acceptance.",
            round(elapsed, 1),
        )

    if status == "ACCEPTED":
        elapsed = (current - accepted_at).total_seconds() if accepted_at else 0.0
        if elapsed > prep_threshold_seconds:
            return DelayClassification(
                "PREP_DELAY",
                f"Restaurant preparation has exceeded {int(prep_threshold_seconds)}s.",
                round(elapsed, 1),
            )
        return DelayClassification(
            "ON_TIME",
            "Restaurant is preparing the order within the expected window.",
            round(elapsed, 1),
        )

    if status == "READY" and not rider_id:
        elapsed = (current - ready_at).total_seconds() if ready_at else 0.0
        expired_count = sum(1 for o in offers if o.get("status") in ("EXPIRED", "REJECTED"))
        pending_count = sum(1 for o in offers if o.get("status") == "PENDING")
        if expired_count > 0:
            return DelayClassification(
                "DISPATCH_TIMEOUT",
                f"{expired_count} rider offer(s) expired or were rejected; re-dispatching.",
                round(elapsed, 1),
            )
        if pending_count == 0 and elapsed > 10.0:
            return DelayClassification(
                "NO_RIDER_AVAILABLE",
                "Order is READY but no eligible online rider has been offered yet.",
                round(elapsed, 1),
            )
        if elapsed > 120.0:
            return DelayClassification(
                "NO_RIDER_AVAILABLE",
                "Order has been waiting for rider assignment beyond 120s.",
                round(elapsed, 1),
            )
        return DelayClassification(
            "ON_TIME",
            "Order is READY and actively being dispatched to a nearby rider.",
            round(elapsed, 1),
        )

    if status == "READY" and rider_id:
        elapsed = (current - ready_at).total_seconds() if ready_at else 0.0
        if elapsed > pickup_threshold_seconds:
            return DelayClassification(
                "TRAFFIC_OR_SLOW_RIDER",
                "A rider is assigned, but pickup is taking longer than expected.",
                round(elapsed, 1),
            )
        return DelayClassification(
            "ON_TIME",
            "Rider is assigned and heading to the restaurant for pickup.",
            round(elapsed, 1),
        )

    if status == "PICKED_UP":
        elapsed = (current - picked_up_at).total_seconds() if picked_up_at else 0.0
        if eta_seconds is not None and elapsed > max(float(eta_seconds) * 1.3, 600.0):
            return DelayClassification(
                "TRAFFIC_OR_SLOW_RIDER",
                "Delivery transit time has exceeded the expected ETA buffer.",
                round(elapsed, 1),
            )
        return DelayClassification(
            "ON_TIME",
            "Rider has picked up the order and is en route to delivery.",
            round(elapsed, 1),
        )

    return DelayClassification("ON_TIME", f"Order is in status {status}.")
