"""Route-aware order batching (up to 2 orders per rider) and surge-aware assignment."""

from dataclasses import dataclass

from app.domain.eta import haversine_km


@dataclass(frozen=True)
class RouteSnapshot:
    order_id: str
    restaurant_lat: float
    restaurant_lng: float
    delivery_lat: float
    delivery_lng: float


@dataclass(frozen=True)
class BatchEvaluation:
    compatible: bool
    pickup_gap_km: float
    dropoff_gap_km: float
    detour_km: float
    bonus_km: float


@dataclass(frozen=True)
class SurgeState:
    demand_count: int
    supply_count: int
    ratio: float
    multiplier: float
    level: str  # NORMAL | MODERATE | HIGH | EXTREME


@dataclass(frozen=True)
class DispatchScore:
    effective_score: float
    distance_km: float
    is_batched: bool
    batched_with_order_id: str | None
    batch_detour_km: float | None
    surge_multiplier: float


def compute_surge_state(
    demand_count: int,
    supply_count: int,
    *,
    surge_enabled: bool = True,
    max_multiplier: float = 1.6,
) -> SurgeState:
    """Compute real-time surge multiplier and tier from unassigned READY demand vs free riders."""
    safe_demand = max(0, int(demand_count))
    safe_supply = max(0, int(supply_count))
    ratio = safe_demand / max(safe_supply, 1)

    if not surge_enabled:
        return SurgeState(
            demand_count=safe_demand,
            supply_count=safe_supply,
            ratio=round(ratio, 3),
            multiplier=1.0,
            level="NORMAL",
        )

    if ratio < 0.8:
        raw_mult, level = 1.0, "NORMAL"
    elif ratio < 1.2:
        raw_mult, level = 1.15, "MODERATE"
    elif ratio < 2.0:
        raw_mult, level = 1.35, "HIGH"
    else:
        raw_mult, level = 1.6, "EXTREME"

    mult = round(min(raw_mult, max(1.0, max_multiplier)), 2)
    return SurgeState(
        demand_count=safe_demand,
        supply_count=safe_supply,
        ratio=round(ratio, 3),
        multiplier=mult,
        level=level,
    )


def get_effective_radii_km(base_radii_km: list[float], surge: SurgeState) -> list[float]:
    """Expand dispatch search radii automatically during HIGH / EXTREME surge."""
    radii = list(base_radii_km) if base_radii_km else [2.0, 5.0, 10.0]
    if surge.level in ("HIGH", "EXTREME"):
        widest = radii[-1]
        expanded = round(widest * 1.5, 1)
        if expanded > widest:
            radii.append(expanded)
    return radii


def evaluate_batch_compatibility(
    existing_order: RouteSnapshot,
    new_order: RouteSnapshot,
    *,
    max_pickup_gap_km: float = 1.0,
    max_detour_km: float = 2.5,
    base_bonus_km: float = 1.5,
) -> BatchEvaluation:
    """Check whether two orders share a compatible pickup & drop-off route.

    Compatibility rules:
    1. Restaurant pickups are within `max_pickup_gap_km` of each other.
    2. Added detour from serving both deliveries in sequence (comparing both
       drop-off orderings) is within `max_detour_km` of the longer direct leg.
    """
    pickup_gap_km = haversine_km(
        existing_order.restaurant_lat,
        existing_order.restaurant_lng,
        new_order.restaurant_lat,
        new_order.restaurant_lng,
    )
    dropoff_gap_km = haversine_km(
        existing_order.delivery_lat,
        existing_order.delivery_lng,
        new_order.delivery_lat,
        new_order.delivery_lng,
    )

    leg_existing = haversine_km(
        existing_order.restaurant_lat,
        existing_order.restaurant_lng,
        existing_order.delivery_lat,
        existing_order.delivery_lng,
    )
    leg_new = haversine_km(
        new_order.restaurant_lat,
        new_order.restaurant_lng,
        new_order.delivery_lat,
        new_order.delivery_lng,
    )

    # Best sequential drop-off detour compared to serving the longer single leg
    route_a = leg_existing + dropoff_gap_km
    route_b = leg_new + dropoff_gap_km
    best_combined = min(route_a, route_b) + pickup_gap_km
    detour_km = max(0.0, best_combined - max(leg_existing, leg_new))

    compatible = pickup_gap_km <= max_pickup_gap_km and detour_km <= max_detour_km

    if compatible:
        # Higher bonus for tighter pickup/dropoff alignment
        tightness = 1.0 - min(1.0, (detour_km / max(max_detour_km, 0.1)) * 0.6)
        bonus_km = round(base_bonus_km * tightness, 3)
    else:
        bonus_km = 0.0

    return BatchEvaluation(
        compatible=compatible,
        pickup_gap_km=round(pickup_gap_km, 3),
        dropoff_gap_km=round(dropoff_gap_km, 3),
        detour_km=round(detour_km, 3),
        bonus_km=bonus_km,
    )


def score_dispatch_candidate(
    *,
    distance_km: float,
    active_order_count: int,
    pending_offer_count: int,
    existing_orders: list[RouteSnapshot],
    new_order: RouteSnapshot,
    surge: SurgeState,
    batching_enabled: bool = True,
    batch_max_orders: int = 2,
    max_pickup_gap_km: float = 1.0,
    max_detour_km: float = 2.5,
    base_bonus_km: float = 1.5,
) -> DispatchScore:
    """Return lower-is-better dispatch score combining distance, batching, and surge load."""
    total_load = active_order_count + pending_offer_count

    # Base load penalty: spread orders across idle riders normally; relax during surge
    per_order_penalty = 0.8 if surge.level == "NORMAL" else (0.45 if surge.level == "MODERATE" else 0.15)
    load_penalty_km = total_load * per_order_penalty

    is_batched = False
    batched_with_order_id: str | None = None
    batch_detour_km: float | None = None
    batch_bonus_km = 0.0
    incompatibility_penalty_km = 0.0

    if batching_enabled and active_order_count == 1 and total_load < batch_max_orders and existing_orders:
        eval_result = evaluate_batch_compatibility(
            existing_orders[0],
            new_order,
            max_pickup_gap_km=max_pickup_gap_km,
            max_detour_km=max_detour_km,
            base_bonus_km=base_bonus_km,
        )
        if eval_result.compatible:
            is_batched = True
            batched_with_order_id = existing_orders[0].order_id
            batch_detour_km = eval_result.detour_km
            # Stronger batching incentive under surge to multiply fleet throughput
            batch_bonus_km = eval_result.bonus_km * surge.multiplier
            load_penalty_km = 0.0
        else:
            # Prefer idle riders or compatible batches over incompatible second stops
            incompatibility_penalty_km = 2.0 if surge.level in ("NORMAL", "MODERATE") else 0.6

    effective_score = round(
        distance_km + load_penalty_km + incompatibility_penalty_km - batch_bonus_km,
        4,
    )
    return DispatchScore(
        effective_score=effective_score,
        distance_km=round(distance_km, 3),
        is_batched=is_batched,
        batched_with_order_id=batched_with_order_id,
        batch_detour_km=batch_detour_km,
        surge_multiplier=surge.multiplier,
    )
