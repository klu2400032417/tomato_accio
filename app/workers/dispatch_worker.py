import asyncio
import json
import logging
import time
import uuid

from sqlalchemy import func, select, text, update
from sqlalchemy.exc import IntegrityError

from app.core.config import get_settings
from app.core.database import get_session_factory
from app.core.models import Order, Rider, RiderOffer
from app.core.redis_client import (
    DISPATCH_QUEUE_KEY,
    DISPATCH_RETRY_KEY,
    DISPATCH_SURGE_KEY,
    RIDERS_GEO_KEY,
    RIDERS_LAST_SEEN_KEY,
    dispatch_lock_key,
    get_redis,
    rider_heartbeat_key,
    rider_offers_channel,
    rider_pos_key,
)
from app.domain.batching_surge import (
    DispatchScore,
    RouteSnapshot,
    compute_surge_state,
    get_effective_radii_km,
    score_dispatch_candidate,
)
from app.realtime.sse_hub import publish_order_event

logger = logging.getLogger("tomato.worker")

_RELEASE_LOCK_LUA = """
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
"""


class DispatchWorker:
    def __init__(self) -> None:
        self._stop_event = asyncio.Event()
        self.settings = get_settings()

    def stop(self) -> None:
        self._stop_event.set()

    async def run(self) -> None:
        logger.info("Dispatch worker started")
        tasks = [
            asyncio.create_task(self._consume_queue_loop(), name="dispatch-consumer"),
            asyncio.create_task(self._expire_and_retry_loop(), name="offer-timeout-loop"),
            asyncio.create_task(self._offline_sweeper_loop(), name="offline-rider-sweeper"),
        ]
        try:
            await self._stop_event.wait()
        finally:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            logger.info("Dispatch worker stopped")

    async def _consume_queue_loop(self) -> None:
        redis = get_redis()
        while not self._stop_event.is_set():
            try:
                item = await redis.blpop(DISPATCH_QUEUE_KEY, timeout=1)
                if item is None:
                    continue
                _, order_id_str = item
                await self.dispatch_order(order_id_str)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Error in dispatch queue consumer loop")
                await asyncio.sleep(0.5)

    async def _expire_and_retry_loop(self) -> None:
        interval = max(0.25, self.settings.dispatch_poll_interval_seconds)
        while not self._stop_event.is_set():
            try:
                await self.expire_overdue_offers()
                await self.promote_due_retries()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Error in offer timeout / retry loop")
            await asyncio.sleep(interval)

    async def _offline_sweeper_loop(self) -> None:
        interval = max(1.0, self.settings.offline_sweep_interval_seconds)
        while not self._stop_event.is_set():
            try:
                await self.sweep_offline_riders()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Error in offline rider sweeper loop")
            await asyncio.sleep(interval)

    async def dispatch_order(self, order_id_str: str) -> str | None:
        """Attempt to create a time-limited offer for the nearest eligible online rider.

        Returns created offer_id string if an offer was created, otherwise None.
        """
        try:
            order_uuid = uuid.UUID(order_id_str)
        except ValueError:
            logger.warning("Ignoring invalid order_id in dispatch queue: %s", order_id_str)
            return None

        redis = get_redis()
        lock_key = dispatch_lock_key(order_id_str)
        lock_token = uuid.uuid4().hex
        acquired = await redis.set(lock_key, lock_token, nx=True, px=5000)
        if not acquired:
            return None

        try:
            session_factory = get_session_factory()
            async with session_factory() as db:
                order = await db.scalar(select(Order).where(Order.id == order_uuid))
                if order is None or order.status != "READY" or order.rider_id is not None:
                    return None

                # Skip if there is already an active, non-expired pending offer for this order
                active_offer_id = await db.scalar(
                    select(RiderOffer.id).where(
                        RiderOffer.order_id == order_uuid,
                        RiderOffer.status == "PENDING",
                        RiderOffer.expires_at > func.now(),
                    )
                )
                if active_offer_id is not None:
                    return None

                # Exclude riders who already rejected/timed out or already have an offer for this order
                excluded_rows = (
                    await db.scalars(
                        select(RiderOffer.rider_id).where(RiderOffer.order_id == order_uuid)
                    )
                ).all()
                excluded_ids = {str(r) for r in excluded_rows}

                # Compute live surge state from unassigned READY demand vs online free riders
                demand_count = int(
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
                supply_count = int(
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
                surge = compute_surge_state(
                    demand_count,
                    supply_count,
                    surge_enabled=self.settings.surge_enabled,
                    max_multiplier=self.settings.surge_max_multiplier,
                )
                await redis.set(
                    DISPATCH_SURGE_KEY,
                    json.dumps(
                        {
                            "demand": surge.demand_count,
                            "supply": surge.supply_count,
                            "ratio": surge.ratio,
                            "multiplier": surge.multiplier,
                            "level": surge.level,
                            "ts": round(time.time(), 3),
                        }
                    ),
                    ex=60,
                )

                new_order_route = RouteSnapshot(
                    order_id=order_id_str,
                    restaurant_lat=order.restaurant_lat,
                    restaurant_lng=order.restaurant_lng,
                    delivery_lat=order.delivery_lat,
                    delivery_lng=order.delivery_lng,
                )

                selected_rider_id: uuid.UUID | None = None
                selected_score: DispatchScore | None = None

                # Expanding radius GEO search (e.g., 2km -> 5km -> 10km, expanded under HIGH/EXTREME surge)
                effective_radii = get_effective_radii_km(
                    self.settings.parsed_dispatch_radii_km, surge
                )
                for radius_km in effective_radii:
                    candidates = await redis.geosearch(
                        name=RIDERS_GEO_KEY,
                        longitude=order.restaurant_lng,
                        latitude=order.restaurant_lat,
                        radius=radius_km,
                        unit="km",
                        sort="ASC",
                        withdist=True,
                        count=50,
                    )
                    if not candidates:
                        continue

                    unexcluded: list[tuple[str, float]] = [
                        (str(member), float(dist))
                        for member, dist in candidates
                        if str(member) not in excluded_ids
                    ]
                    if not unexcluded:
                        continue

                    # Verify live Redis heartbeat (>60s silence excluded even before sweeper runs)
                    hb_pipe = redis.pipeline(transaction=False)
                    for cand_id, _ in unexcluded:
                        hb_pipe.exists(rider_heartbeat_key(cand_id))
                    hb_results = await hb_pipe.execute()

                    online_candidates: list[tuple[uuid.UUID, float]] = []
                    for (cand_id, dist), is_alive in zip(unexcluded, hb_results):
                        if is_alive:
                            try:
                                online_candidates.append((uuid.UUID(cand_id), dist))
                            except ValueError:
                                continue

                    if not online_candidates:
                        continue

                    cand_uuids = [c[0] for c in online_candidates]
                    riders_rows = (
                        await db.scalars(
                            select(Rider).where(
                                Rider.id.in_(cand_uuids),
                                Rider.is_online.is_(True),
                                Rider.active_order_count < Rider.capacity,
                            )
                        )
                    ).all()
                    riders_map = {r.id: r for r in riders_rows}

                    if not riders_map:
                        continue

                    # Count active pending offers per candidate to avoid flooding the single closest rider
                    pending_counts_rows = (
                        await db.execute(
                            select(RiderOffer.rider_id, func.count(RiderOffer.id))
                            .where(
                                RiderOffer.rider_id.in_(list(riders_map.keys())),
                                RiderOffer.status == "PENDING",
                                RiderOffer.expires_at > func.now(),
                            )
                            .group_by(RiderOffer.rider_id)
                        )
                    ).all()
                    pending_map = {row[0]: int(row[1]) for row in pending_counts_rows}

                    # Fetch active orders for riders carrying 1 order to evaluate route batching
                    busy_rider_ids = [
                        rid for rid, r in riders_map.items() if r.active_order_count == 1
                    ]
                    active_orders_by_rider: dict[uuid.UUID, list[RouteSnapshot]] = {}
                    if self.settings.batching_enabled and busy_rider_ids:
                        active_rows = (
                            await db.scalars(
                                select(Order).where(
                                    Order.rider_id.in_(busy_rider_ids),
                                    Order.status.in_(("READY", "PICKED_UP")),
                                )
                            )
                        ).all()
                        for ao in active_rows:
                            if ao.rider_id is not None:
                                active_orders_by_rider.setdefault(ao.rider_id, []).append(
                                    RouteSnapshot(
                                        order_id=str(ao.id),
                                        restaurant_lat=ao.restaurant_lat,
                                        restaurant_lng=ao.restaurant_lng,
                                        delivery_lat=ao.delivery_lat,
                                        delivery_lng=ao.delivery_lng,
                                    )
                                )

                    # Score eligible riders (distance + surge load penalty + route batching bonus)
                    for cand_uuid, dist in online_candidates:
                        rider = riders_map.get(cand_uuid)
                        if rider is None:
                            continue
                        pending_for_rider = pending_map.get(cand_uuid, 0)
                        if rider.active_order_count + pending_for_rider >= rider.capacity:
                            continue
                        score = score_dispatch_candidate(
                            distance_km=dist,
                            active_order_count=rider.active_order_count,
                            pending_offer_count=pending_for_rider,
                            existing_orders=active_orders_by_rider.get(cand_uuid, []),
                            new_order=new_order_route,
                            surge=surge,
                            batching_enabled=self.settings.batching_enabled,
                            batch_max_orders=self.settings.batch_max_orders,
                            max_pickup_gap_km=self.settings.batch_pickup_radius_km,
                            max_detour_km=self.settings.batch_max_detour_km,
                            base_bonus_km=self.settings.batch_bonus_km,
                        )
                        if (
                            selected_score is None
                            or score.effective_score < selected_score.effective_score
                        ):
                            selected_rider_id = cand_uuid
                            selected_score = score

                    if selected_rider_id is not None:
                        break

                if selected_rider_id is None or selected_score is None:
                    # Retry in 3 seconds so orders are never silently dropped
                    retry_at = time.time() + 3.0
                    await redis.zadd(DISPATCH_RETRY_KEY, {order_id_str: retry_at})
                    logger.info(
                        "No eligible rider found for order; scheduled retry",
                        extra={"order_id": order_id_str},
                    )
                    return None

                ttl = int(self.settings.offer_ttl_seconds)
                offer_id = uuid.uuid4()
                expires_expr = func.now() + text(f"interval '{ttl} seconds'")
                offer = RiderOffer(
                    id=offer_id,
                    order_id=order_uuid,
                    rider_id=selected_rider_id,
                    status="PENDING",
                    expires_at=expires_expr,  # type: ignore[arg-type]
                )
                db.add(offer)
                try:
                    await db.commit()
                except IntegrityError:
                    await db.rollback()
                    return None

                # Notify rider + order SSE stream with batching & surge metadata
                await redis.publish(
                    rider_offers_channel(str(selected_rider_id)),
                    json.dumps(
                        {
                            "offer_id": str(offer_id),
                            "order_id": order_id_str,
                            "is_batched": selected_score.is_batched,
                            "batched_with_order_id": selected_score.batched_with_order_id,
                            "surge_multiplier": selected_score.surge_multiplier,
                            "surge_level": surge.level,
                        }
                    ),
                )
                await publish_order_event(
                    order_id_str,
                    "dispatch_offered",
                    {
                        "offer_id": str(offer_id),
                        "offered_rider_id": str(selected_rider_id),
                        "distance_km": selected_score.distance_km,
                        "dispatch_score": selected_score.effective_score,
                        "is_batched": selected_score.is_batched,
                        "batched_with_order_id": selected_score.batched_with_order_id,
                        "batch_detour_km": selected_score.batch_detour_km,
                        "surge_multiplier": selected_score.surge_multiplier,
                        "surge_level": surge.level,
                        "expires_in_seconds": ttl,
                    },
                )
                logger.info(
                    "Created dispatch offer",
                    extra={
                        "order_id": order_id_str,
                        "rider_id": str(selected_rider_id),
                        "offer_id": str(offer_id),
                    },
                )
                return str(offer_id)
        finally:
            try:
                await redis.eval(_RELEASE_LOCK_LUA, 1, lock_key, lock_token)
            except Exception:
                pass

    async def expire_overdue_offers(self) -> int:
        """Mark expired PENDING offers as EXPIRED and re-enqueue unassigned READY orders."""
        session_factory = get_session_factory()
        orders_to_redispatch: list[str] = []
        expired_count = 0

        async with session_factory() as db:
            overdue = (
                await db.scalars(
                    select(RiderOffer)
                    .where(
                        RiderOffer.status == "PENDING",
                        RiderOffer.expires_at <= func.now(),
                    )
                    .with_for_update(skip_locked=True)
                    .limit(100)
                )
            ).all()

            if not overdue:
                return 0

            affected_order_ids: set[uuid.UUID] = set()
            for offer in overdue:
                offer.status = "EXPIRED"
                offer.responded_at = func.now()  # type: ignore[assignment]
                affected_order_ids.add(offer.order_id)
                expired_count += 1

            await db.flush()

            ready_unassigned = (
                await db.scalars(
                    select(Order.id).where(
                        Order.id.in_(list(affected_order_ids)),
                        Order.status == "READY",
                        Order.rider_id.is_(None),
                    )
                )
            ).all()
            orders_to_redispatch = [str(oid) for oid in ready_unassigned]
            await db.commit()

        if orders_to_redispatch:
            redis = get_redis()
            await redis.rpush(DISPATCH_QUEUE_KEY, *orders_to_redispatch)
            logger.info(
                "Expired %d overdue offer(s); re-queued %d order(s)",
                expired_count,
                len(orders_to_redispatch),
            )
        return expired_count

    async def promote_due_retries(self) -> int:
        redis = get_redis()
        now_ts = time.time()
        due_orders = await redis.zrangebyscore(DISPATCH_RETRY_KEY, "-inf", now_ts, start=0, num=100)
        if not due_orders:
            return 0
        pipe = redis.pipeline(transaction=True)
        pipe.zrem(DISPATCH_RETRY_KEY, *due_orders)
        pipe.rpush(DISPATCH_QUEUE_KEY, *due_orders)
        await pipe.execute()
        return len(due_orders)

    async def sweep_offline_riders(self) -> int:
        """Mark riders silent for > heartbeat TTL as offline and remove from Redis GEO."""
        redis = get_redis()
        cutoff_ts = time.time() - float(self.settings.rider_heartbeat_ttl_seconds)
        stale_ids = await redis.zrangebyscore(RIDERS_LAST_SEEN_KEY, "-inf", cutoff_ts, start=0, num=500)
        if not stale_ids:
            return 0

        # Confirm heartbeat key really expired (avoid race with a just-arrived ping)
        pipe = redis.pipeline(transaction=False)
        for rid in stale_ids:
            pipe.exists(rider_heartbeat_key(rid))
        alive_flags = await pipe.execute()

        truly_offline = [rid for rid, alive in zip(stale_ids, alive_flags) if not alive]
        if not truly_offline:
            return 0

        rm_pipe = redis.pipeline(transaction=False)
        rm_pipe.zrem(RIDERS_GEO_KEY, *truly_offline)
        rm_pipe.zrem(RIDERS_LAST_SEEN_KEY, *truly_offline)
        for rid in truly_offline:
            rm_pipe.delete(rider_pos_key(rid))
        await rm_pipe.execute()

        offline_uuids: list[uuid.UUID] = []
        for rid in truly_offline:
            try:
                offline_uuids.append(uuid.UUID(rid))
            except ValueError:
                continue

        if offline_uuids:
            session_factory = get_session_factory()
            async with session_factory() as db:
                await db.execute(
                    update(Rider)
                    .where(Rider.id.in_(offline_uuids))
                    .values(is_online=False)
                )
                await db.commit()

        logger.info("Swept %d offline rider(s) from Redis GEO", len(truly_offline))
        return len(truly_offline)
