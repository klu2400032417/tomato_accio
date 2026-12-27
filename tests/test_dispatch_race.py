"""Concurrent integration tests against real PostgreSQL + Redis.

Covers:
1. Two riders accepting the same order concurrently -> exactly 1 succeeds, 1 gets 409.
2. A rider with capacity=2 receiving 3 simultaneous accepts -> at most 2 succeed.
3. Accepting after the 30s timeout -> rejected with 409 OFFER_EXPIRED.
4. Forged & replayed payment webhooks -> rejected with 401; duplicate webhook idempotent.
5. Idempotent POST /api/orders -> returns same order ID without creating duplicates.
6. Illegal order state transitions & unpaid accept -> rejected with uniform error shape.
7. Eval hooks, async dispatch worker offer creation, live location + ETA, SSE snapshot, AI support.
"""

import asyncio
import json
import os
import time
import uuid

import httpx
import pytest
import pytest_asyncio
from sqlalchemy import func, select, text

os.environ.setdefault("RUN_EMBEDDED_WORKER", "false")
os.environ.setdefault("ENABLE_EVAL_HOOKS", "true")
os.environ.setdefault("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test")
os.environ.setdefault("RATE_LIMIT_ENABLED", "false")

from app.core.config import get_settings
from app.core.database import dispose_db, get_session_factory, init_db
from app.core.hmac_utils import build_signature_header
from app.core.models import Order, Rider, RiderOffer
from app.core.redis_client import close_redis, get_redis, rider_heartbeat_key
from app.main import app
from app.workers.dispatch_worker import DispatchWorker

pytestmark = pytest.mark.asyncio(loop_scope="session")


def _assert_uniform_error(resp: httpx.Response, expected_status: int, expected_code: str | None = None):
    assert resp.status_code == expected_status, f"Expected {expected_status}, got {resp.status_code}: {resp.text}"
    body = resp.json()
    assert "error" in body, f"Missing 'error' envelope in {body}"
    err = body["error"]
    assert "code" in err and "message" in err and "details" in err
    if expected_code is not None:
        assert err["code"] == expected_code, f"Expected code {expected_code}, got {err['code']}"


@pytest_asyncio.fixture(scope="session")
async def client():
    await init_db()
    await get_redis().ping()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
        yield c
    await close_redis()
    await dispose_db()


_COORDS_COUNTER = 0


def _next_near() -> dict[str, float]:
    global _COORDS_COUNTER
    _COORDS_COUNTER += 1
    # Space each test by ~1 degree (>100km), well beyond the 10km dispatch radius
    return {"lat": 10.0 + _COORDS_COUNTER * 1.0, "lng": 75.0 + _COORDS_COUNTER * 1.0}


async def _seed_actors(
    client: httpx.AsyncClient,
    riders=2,
    restaurants=1,
    customers=1,
    capacity=2,
    near: dict[str, float] | None = None,
):
    coords = near or _next_near()
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": riders,
            "restaurants": restaurants,
            "customers": customers,
            "near": coords,
            "rider_capacity": capacity,
        },
    )
    assert resp.status_code == 200, resp.text
    data = resp.json()
    data["_near"] = coords
    return data


async def _create_order(
    client: httpx.AsyncClient,
    customer_token: str,
    restaurant_id: str,
    idem_key: str | None = None,
    total: float = 19.99,
    near: dict[str, float] | None = None,
) -> tuple[httpx.Response, str]:
    key = idem_key or f"idem-{uuid.uuid4().hex}"
    coords = near or {"lat": 12.9716, "lng": 77.5946}
    resp = await client.post(
        "/api/orders",
        headers={
            "Authorization": f"Bearer {customer_token}",
            "Idempotency-Key": key,
        },
        json={
            "restaurant_id": restaurant_id,
            "total": total,
            "delivery_lat": coords["lat"] + 0.01,
            "delivery_lng": coords["lng"] + 0.01,
        },
    )
    return resp, key


async def _pay_order(client: httpx.AsyncClient, order_id: str, amount: float = 19.99, event_id: str | None = None):
    secret = get_settings().payment_webhook_secret
    raw = json.dumps(
        {
            "id": event_id or f"evt_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": amount},
        }
    ).encode("utf-8")
    sig = build_signature_header(secret, raw)
    return await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": sig},
    )


async def _mark_order_ready(client: httpx.AsyncClient, restaurant_token: str, order_id: str):
    headers = {"Authorization": f"Bearer {restaurant_token}"}
    r1 = await client.post(f"/api/orders/{order_id}/status", json={"status": "ACCEPTED"}, headers=headers)
    assert r1.status_code == 200, r1.text
    r2 = await client.post(f"/api/orders/{order_id}/status", json={"status": "READY"}, headers=headers)
    assert r2.status_code == 200, r2.text
    return r2.json()


async def _insert_offer(order_id: str, rider_id: str, ttl_seconds: int = 30) -> str:
    factory = get_session_factory()
    offer_id = uuid.uuid4()
    async with factory() as db:
        offer = RiderOffer(
            id=offer_id,
            order_id=uuid.UUID(order_id),
            rider_id=uuid.UUID(rider_id),
            status="PENDING",
            expires_at=func.now() + text(f"interval '{int(ttl_seconds)} seconds'"),
        )
        db.add(offer)
        await db.commit()
    return str(offer_id)


async def test_idempotent_create_order_and_concurrent_replay(client: httpx.AsyncClient):
    actors = await _seed_actors(client, riders=0, restaurants=1, customers=1)
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    key = f"idem-replay-{uuid.uuid4().hex}"

    # Concurrent duplicate creation with same Idempotency-Key
    r1, r2 = await asyncio.gather(
        _create_order(client, cust["token"], rest["id"], idem_key=key),
        _create_order(client, cust["token"], rest["id"], idem_key=key),
    )
    resp1, _ = r1
    resp2, _ = r2
    assert resp1.status_code in (200, 201)
    assert resp2.status_code in (200, 201)
    o1 = resp1.json()
    o2 = resp2.json()
    assert o1["id"] == o2["id"]
    for required_key in (
        "id",
        "status",
        "total",
        "restaurant_id",
        "customer_id",
        "rider_id",
        "payment_status",
        "created_at",
        "updated_at",
        "eta_seconds",
    ):
        assert required_key in o1

    # Missing Idempotency-Key returns uniform 400 error
    bad = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"restaurant_id": rest["id"], "total": 10.0},
    )
    _assert_uniform_error(bad, 400, "MISSING_IDEMPOTENCY_KEY")


async def test_forged_replayed_and_idempotent_payment_webhooks(client: httpx.AsyncClient):
    actors = await _seed_actors(client, riders=0, restaurants=1, customers=1)
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    resp, _ = await _create_order(client, cust["token"], rest["id"])
    order_id = resp.json()["id"]

    secret = get_settings().payment_webhook_secret
    evt_id = f"evt_idem_{uuid.uuid4().hex}"
    raw = json.dumps(
        {
            "id": evt_id,
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": 19.99},
        }
    ).encode("utf-8")

    # Forged signature
    forged_sig = build_signature_header("wrong_secret", raw)
    bad1 = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": forged_sig},
    )
    _assert_uniform_error(bad1, 401, "INVALID_WEBHOOK_SIGNATURE")

    # Missing signature
    bad2 = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json"},
    )
    _assert_uniform_error(bad2, 401, "MISSING_SIGNATURE")

    # Replayed stale timestamp (>300s)
    stale_sig = build_signature_header(secret, raw, timestamp=int(time.time()) - 600)
    bad3 = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": stale_sig},
    )
    _assert_uniform_error(bad3, 401, "WEBHOOK_TIMESTAMP_EXPIRED")

    # Valid webhook processes cleanly
    valid_sig = build_signature_header(secret, raw)
    ok1 = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": valid_sig},
    )
    assert ok1.status_code == 200
    assert ok1.json()["status"] == "processed"
    assert ok1.json()["payment_status"] == "SUCCEEDED"

    # Replaying exact same webhook event ID is idempotent
    ok2 = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": valid_sig},
    )
    assert ok2.status_code == 200
    assert ok2.json()["status"] == "duplicate"


async def test_illegal_order_state_transitions_and_unpaid_guard(client: httpx.AsyncClient):
    actors = await _seed_actors(client, riders=1, restaurants=1, customers=1)
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    resp, _ = await _create_order(client, cust["token"], rest["id"])
    order_id = resp.json()["id"]

    # Restaurant cannot accept unpaid order
    unpaid = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "ACCEPTED"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    _assert_uniform_error(unpaid, 409, "PAYMENT_REQUIRED")

    # Pay order
    paid = await _pay_order(client, order_id)
    assert paid.status_code == 200

    # Cannot skip PLACED -> READY
    skip = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "READY"},
        headers={"Authorization": f"Bearer {rest['token']}"},
    )
    _assert_uniform_error(skip, 409, "INVALID_STATE_TRANSITION")

    # Wrong role cannot accept
    wrong_role = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "ACCEPTED"},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    _assert_uniform_error(wrong_role, 403, "FORBIDDEN")

    # Legal transition to ACCEPTED -> READY
    await _mark_order_ready(client, rest["token"], order_id)

    # Assign rider via offer accept, move to PICKED_UP, then verify CANCELLED is rejected
    offer_id = await _insert_offer(order_id, rider["id"], ttl_seconds=30)
    acc = await client.post(
        f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert acc.status_code == 200

    pick = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "PICKED_UP"},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert pick.status_code == 200

    cancel_after_pickup = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "CANCELLED"},
        headers={"Authorization": f"Bearer {cust['token']}"},
    )
    _assert_uniform_error(cancel_after_pickup, 409, "INVALID_STATE_TRANSITION")

    # Deliver & confirm active_order_count decremented back to 0
    deliv = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "DELIVERED"},
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert deliv.status_code == 200

    async with get_session_factory()() as db:
        r_row = await db.scalar(select(Rider).where(Rider.id == uuid.UUID(rider["id"])))
        assert r_row is not None and r_row.active_order_count == 0


async def test_two_riders_accept_same_order_concurrently(client: httpx.AsyncClient):
    actors = await _seed_actors(client, riders=2, restaurants=1, customers=1, capacity=2)
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider1, rider2 = actors["riders"][0], actors["riders"][1]

    resp, _ = await _create_order(client, cust["token"], rest["id"])
    order_id = resp.json()["id"]
    await _pay_order(client, order_id)
    await _mark_order_ready(client, rest["token"], order_id)

    offer1 = await _insert_offer(order_id, rider1["id"], ttl_seconds=30)
    offer2 = await _insert_offer(order_id, rider2["id"], ttl_seconds=30)

    res1, res2 = await asyncio.gather(
        client.post(
            f"/api/riders/{rider1['id']}/offers/{offer1}/accept",
            headers={"Authorization": f"Bearer {rider1['token']}"},
        ),
        client.post(
            f"/api/riders/{rider2['id']}/offers/{offer2}/accept",
            headers={"Authorization": f"Bearer {rider2['token']}"},
        ),
    )

    statuses = sorted([res1.status_code, res2.status_code])
    assert statuses == [200, 409], f"Expected [200, 409], got {statuses}: {res1.text} | {res2.text}"

    loser = res1 if res1.status_code == 409 else res2
    _assert_uniform_error(loser, 409)

    # DB invariant: exactly 1 accepted offer & order assigned to winner
    async with get_session_factory()() as db:
        accepted_offers = (
            await db.scalars(
                select(RiderOffer).where(
                    RiderOffer.order_id == uuid.UUID(order_id),
                    RiderOffer.status == "ACCEPTED",
                )
            )
        ).all()
        assert len(accepted_offers) == 1
        order_row = await db.scalar(select(Order).where(Order.id == uuid.UUID(order_id)))
        assert order_row is not None and order_row.rider_id == accepted_offers[0].rider_id


async def test_rider_capacity_enforced_under_simultaneous_accepts(client: httpx.AsyncClient):
    actors = await _seed_actors(client, riders=1, restaurants=1, customers=1, capacity=2)
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    order_ids = []
    offer_ids = []
    for _ in range(3):
        resp, _ = await _create_order(client, cust["token"], rest["id"])
        oid = resp.json()["id"]
        await _pay_order(client, oid)
        await _mark_order_ready(client, rest["token"], oid)
        order_ids.append(oid)
        offer_ids.append(await _insert_offer(oid, rider["id"], ttl_seconds=30))

    responses = await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
            for offer_id in offer_ids
        ]
    )

    codes = sorted(r.status_code for r in responses)
    assert codes == [200, 200, 409], f"Expected [200, 200, 409], got {codes}"

    rejected = [r for r in responses if r.status_code == 409][0]
    _assert_uniform_error(rejected, 409, "RIDER_AT_CAPACITY")

    async with get_session_factory()() as db:
        r_row = await db.scalar(select(Rider).where(Rider.id == uuid.UUID(rider["id"])))
        assert r_row is not None and r_row.active_order_count == 2


async def test_accept_after_offer_timeout_rejected(client: httpx.AsyncClient):
    actors = await _seed_actors(client, riders=2, restaurants=1, customers=1, capacity=2)
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider_by_id = {r["id"]: r for r in actors["riders"]}

    resp, _ = await _create_order(client, cust["token"], rest["id"], near=actors["_near"])
    order_id = resp.json()["id"]
    await _pay_order(client, order_id)
    await _mark_order_ready(client, rest["token"], order_id)

    # Wait briefly for the live worker to offer one of the two seeded riders (or trigger manually)
    worker = DispatchWorker()
    first_offer_row = None
    for _ in range(15):
        async with get_session_factory()() as db:
            first_offer_row = await db.scalar(
                select(RiderOffer).where(
                    RiderOffer.order_id == uuid.UUID(order_id),
                    RiderOffer.status == "PENDING",
                )
            )
        if first_offer_row is not None:
            break
        await worker.dispatch_order(order_id)
        await asyncio.sleep(0.1)

    assert first_offer_row is not None, "Expected dispatch worker to create initial offer"
    first_rider = rider_by_id[str(first_offer_row.rider_id)]
    second_rider = next(r for r in actors["riders"] if r["id"] != first_rider["id"])
    expired_offer_id = str(first_offer_row.id)

    # Force server-side DB expiry (-1s in PostgreSQL clock)
    from sqlalchemy import update as sa_update

    async with get_session_factory()() as db:
        await db.execute(
            sa_update(RiderOffer)
            .where(RiderOffer.id == uuid.UUID(expired_offer_id))
            .values(expires_at=func.now() - text("interval '1 second'"))
        )
        await db.commit()

    # Expired offer must NOT appear in GET /api/riders/:id/offers
    list_resp = await client.get(
        f"/api/riders/{first_rider['id']}/offers",
        headers={"Authorization": f"Bearer {first_rider['token']}"},
    )
    assert list_resp.status_code == 200
    assert all(o["offer_id"] != expired_offer_id for o in list_resp.json()["offers"])

    # Accepting expired offer must return 409 OFFER_EXPIRED
    acc = await client.post(
        f"/api/riders/{first_rider['id']}/offers/{expired_offer_id}/accept",
        headers={"Authorization": f"Bearer {first_rider['token']}"},
    )
    _assert_uniform_error(acc, 409, "OFFER_EXPIRED")

    # Worker re-dispatch excludes first_rider and offers to second_rider
    new_offer_id = None
    for _ in range(15):
        r2_offers = await client.get(
            f"/api/riders/{second_rider['id']}/offers",
            headers={"Authorization": f"Bearer {second_rider['token']}"},
        )
        assert r2_offers.status_code == 200
        matching = [o["offer_id"] for o in r2_offers.json()["offers"] if o["order_id"] == order_id]
        if matching:
            new_offer_id = matching[0]
            break
        await worker.dispatch_order(order_id)
        await asyncio.sleep(0.1)

    assert new_offer_id is not None, "Expected expired order to be re-dispatched to second rider"


async def test_offline_rider_excluded_and_support_endpoint(client: httpx.AsyncClient):
    actors = await _seed_actors(client, riders=1, restaurants=1, customers=1, capacity=2)
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    resp, _ = await _create_order(client, cust["token"], rest["id"], near=actors["_near"])
    order_id = resp.json()["id"]
    await _pay_order(client, order_id)
    await _mark_order_ready(client, rest["token"], order_id)

    # Simulate rider silent >60s by deleting heartbeat key
    redis = get_redis()
    await redis.delete(rider_heartbeat_key(rider["id"]))

    worker = DispatchWorker()
    offer_id = await worker.dispatch_order(order_id)
    assert offer_id is None, "Offline rider with expired heartbeat must not receive offers"

    # Support endpoint returns grounded answer + structured classification
    sup = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"order_id": order_id, "question": "Where is my order and why is it late?"},
    )
    assert sup.status_code == 200, sup.text
    data = sup.json()
    assert data["order_id"] == order_id
    assert data["data_snapshot"]["order"]["status"] == "READY"
    assert data["delay_classification"]["code"] in (
        "NO_RIDER_AVAILABLE",
        "ON_TIME",
        "DISPATCH_TIMEOUT",
    )
    assert len(data["tool_calls"]) >= 3


async def test_sse_stream_emits_initial_snapshot_and_location_update(client: httpx.AsyncClient):
    actors = await _seed_actors(client, riders=1, restaurants=1, customers=1, capacity=2)
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    resp, _ = await _create_order(client, cust["token"], rest["id"], near=actors["_near"])
    order_id = resp.json()["id"]
    await _pay_order(client, order_id)
    await _mark_order_ready(client, rest["token"], order_id)

    # Assign rider
    offer_id = await _insert_offer(order_id, rider["id"], ttl_seconds=30)
    acc = await client.post(
        f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert acc.status_code == 200

    # Verify SSE generator emits initial snapshot immediately AND receives live Pub/Sub location update
    from app.api.orders import serialize_order
    from app.realtime.sse_hub import stream_order_events

    order_data = (
        await client.get(
            f"/api/orders/{order_id}",
            headers={"Authorization": f"Bearer {cust['token']}"},
        )
    ).json()
    initial_snapshot = {
        "event": "snapshot",
        "order": order_data,
        "rider_location": None,
        "eta_seconds": order_data["eta_seconds"],
    }

    gen = stream_order_events(order_id, initial_snapshot, keepalive_seconds=5.0)
    try:
        first_chunk = await asyncio.wait_for(gen.__anext__(), timeout=3.0)
        assert "event: snapshot" in first_chunk
        first_data_line = next(l for l in first_chunk.splitlines() if l.startswith("data:"))
        snapshot = json.loads(first_data_line[len("data:"):].strip())
        assert snapshot["order"]["id"] == order_id
        assert snapshot["order"]["rider_id"] == rider["id"]

        # Location ping publishes live coordinates + recomputed ETA to Redis Pub/Sub
        loc_resp = await client.post(
            f"/api/riders/{rider['id']}/location",
            headers={"Authorization": f"Bearer {rider['token']}"},
            json={"lat": actors["_near"]["lat"] + 0.002, "lng": actors["_near"]["lng"] + 0.002},
        )
        assert loc_resp.status_code == 200
        assert loc_resp.json()["published_orders"] == 1

        second_chunk = await asyncio.wait_for(gen.__anext__(), timeout=3.0)
        assert "event: location" in second_chunk
        second_data_line = next(l for l in second_chunk.splitlines() if l.startswith("data:"))
        loc_event = json.loads(second_data_line[len("data:"):].strip())
        assert loc_event["rider_id"] == rider["id"]
        assert loc_event["eta_seconds"] is not None
        assert "lat" in loc_event["rider_location"]
    finally:
        await gen.aclose()


async def test_dispatch_metrics_and_route_batching(client: httpx.AsyncClient):
    metrics_resp = await client.get("/api/dispatch/metrics")
    assert metrics_resp.status_code == 200, metrics_resp.text
    metrics = metrics_resp.json()
    assert metrics["surge"]["enabled"] is True
    assert metrics["batching"]["enabled"] is True
    assert metrics["batching"]["max_orders_per_route"] == 2
    assert metrics["rate_limit"]["requests"] == 3000

    # Isolated zone with 1 rider (capacity=2) and 2 orders on the exact same route
    actors = await _seed_actors(client, riders=1, restaurants=1, customers=1, capacity=2)
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    r1, _ = await _create_order(client, cust["token"], rest["id"], near=actors["_near"])
    r2, _ = await _create_order(client, cust["token"], rest["id"], near=actors["_near"])
    order1_id = r1.json()["id"]
    order2_id = r2.json()["id"]

    await _pay_order(client, order1_id)
    await _pay_order(client, order2_id)
    await _mark_order_ready(client, rest["token"], order1_id)
    await _mark_order_ready(client, rest["token"], order2_id)

    # First order offered & accepted (reuse if live worker already offered it)
    offers1 = (
        await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
    ).json()["offers"]
    match1 = [o["offer_id"] for o in offers1 if o["order_id"] == order1_id]
    offer1_id = match1[0] if match1 else await _insert_offer(order1_id, rider["id"], ttl_seconds=30)
    acc1 = await client.post(
        f"/api/riders/{rider['id']}/offers/{offer1_id}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert acc1.status_code == 200
    assert acc1.json()["is_batched"] is False
    assert acc1.json()["active_order_count"] == 1

    # Second route-compatible order dispatched onto the same rider as a 2-order batch
    worker = DispatchWorker()
    offer2_id = None
    for _ in range(15):
        offers_resp = await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        assert offers_resp.status_code == 200
        matching = [o["offer_id"] for o in offers_resp.json()["offers"] if o["order_id"] == order2_id]
        if matching:
            offer2_id = matching[0]
            break
        created = await worker.dispatch_order(order2_id)
        if created:
            offer2_id = created
            break
        await asyncio.sleep(0.1)
    assert offer2_id is not None, "Expected second compatible order to be offered for batching"

    acc2 = await client.post(
        f"/api/riders/{rider['id']}/offers/{offer2_id}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert acc2.status_code == 200, acc2.text
    assert acc2.json()["is_batched"] is True
    assert acc2.json()["active_order_count"] == 2

    metrics_after = (await client.get("/api/dispatch/metrics")).json()
    assert metrics_after["batching"]["active_batched_riders"] >= 1
