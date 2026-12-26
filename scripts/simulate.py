"""Async load simulator for Tomato Live: 200 orders + 100 moving riders.

Usage:
    python scripts/simulate.py --base-url http://localhost:8000 --orders 200 --riders 100
"""

import argparse
import asyncio
import hashlib
import hmac
import json
import os
import random
import time
import uuid
from collections import Counter


def sign_webhook(secret: str, raw_body: bytes, timestamp: int | None = None) -> str:
    ts = int(time.time()) if timestamp is None else timestamp
    signed = f"{ts}.".encode("utf-8") + raw_body
    digest = hmac.new(secret.encode("utf-8"), signed, hashlib.sha256).hexdigest()
    return f"t={ts},v1={digest}"


async def run_rider_loop(
    client,
    rider: dict,
    base_lat: float,
    base_lng: float,
    stop_event: asyncio.Event,
    stats: dict,
    ping_interval: float,
) -> None:
    headers = {"Authorization": f"Bearer {rider['token']}"}
    lat = base_lat + random.uniform(-0.015, 0.015)
    lng = base_lng + random.uniform(-0.015, 0.015)
    dlat = random.uniform(-0.0004, 0.0004)
    dlng = random.uniform(-0.0004, 0.0004)
    last_ping = 0.0

    while not stop_event.is_set():
        now = time.monotonic()
        if now - last_ping >= ping_interval:
            lat += dlat
            lng += dlng
            try:
                r = await client.post(
                    f"/api/riders/{rider['id']}/location",
                    json={"lat": lat, "lng": lng},
                    headers=headers,
                )
                if r.status_code == 200:
                    stats["location_pings"] += 1
                else:
                    stats["errors"][f"loc_{r.status_code}"] += 1
            except Exception as exc:
                stats["errors"][f"loc_exc_{type(exc).__name__}"] += 1
            last_ping = now

        # Poll pending offers and accept up to capacity
        try:
            r = await client.get(f"/api/riders/{rider['id']}/offers", headers=headers)
            if r.status_code == 200:
                offers = r.json().get("offers", [])
                for offer in offers:
                    offer_id = offer["offer_id"]
                    order_id = offer["order_id"]
                    acc = await client.post(
                        f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
                        headers=headers,
                    )
                    if acc.status_code == 200:
                        stats["offers_accepted"] += 1
                        stats["assigned_riders"][order_id] = rider["id"]
                        # Complete pickup & delivery shortly after accept
                        asyncio.create_task(
                            complete_order_delivery(client, rider, order_id, stats)
                        )
                    elif acc.status_code == 409:
                        stats["offers_conflict"] += 1
                    else:
                        stats["errors"][f"accept_{acc.status_code}"] += 1
        except Exception as exc:
            stats["errors"][f"offer_exc_{type(exc).__name__}"] += 1

        await asyncio.sleep(0.5)


async def complete_order_delivery(client, rider: dict, order_id: str, stats: dict) -> None:
    headers = {"Authorization": f"Bearer {rider['token']}"}
    await asyncio.sleep(random.uniform(0.1, 0.4))
    p = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "PICKED_UP"},
        headers=headers,
    )
    if p.status_code != 200:
        stats["errors"][f"pickup_{p.status_code}"] += 1
        return
    await asyncio.sleep(random.uniform(0.1, 0.4))
    d = await client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "DELIVERED"},
        headers=headers,
    )
    if d.status_code == 200:
        stats["orders_delivered"] += 1
    else:
        stats["errors"][f"deliver_{d.status_code}"] += 1


async def create_and_ready_order(
    client,
    customer: dict,
    restaurant: dict,
    webhook_secret: str,
    base_lat: float,
    base_lng: float,
    sem: asyncio.Semaphore,
    stats: dict,
) -> str | None:
    async with sem:
        idem_key = f"sim-{uuid.uuid4().hex}"
        t0 = time.perf_counter()
        create_resp = await client.post(
            "/api/orders",
            headers={
                "Authorization": f"Bearer {customer['token']}",
                "Idempotency-Key": idem_key,
            },
            json={
                "restaurant_id": restaurant["id"],
                "items": [{"name": "Margherita Pizza", "quantity": 1, "price": 12.50}],
                "delivery_lat": base_lat + random.uniform(-0.02, 0.02),
                "delivery_lng": base_lng + random.uniform(-0.02, 0.02),
            },
        )
        if create_resp.status_code not in (200, 201):
            stats["errors"][f"order_{create_resp.status_code}"] += 1
            return None
        order = create_resp.json()
        order_id = order["id"]
        stats["orders_created"] += 1
        stats["create_latencies_ms"].append((time.perf_counter() - t0) * 1000.0)

        # Signed payment webhook
        wh_payload = json.dumps(
            {
                "id": f"evt_sim_{uuid.uuid4().hex}",
                "type": "payment.succeeded",
                "data": {"order_id": order_id, "amount": order["total"]},
            }
        ).encode("utf-8")
        wh_resp = await client.post(
            "/api/payments/webhook",
            content=wh_payload,
            headers={
                "Content-Type": "application/json",
                "X-Signature": sign_webhook(webhook_secret, wh_payload),
            },
        )
        if wh_resp.status_code != 200:
            stats["errors"][f"webhook_{wh_resp.status_code}"] += 1
            return None

        # Restaurant ACCEPTED -> READY
        rest_headers = {"Authorization": f"Bearer {restaurant['token']}"}
        acc = await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "ACCEPTED"},
            headers=rest_headers,
        )
        if acc.status_code != 200:
            stats["errors"][f"rest_accept_{acc.status_code}"] += 1
            return None
        rdy = await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "READY"},
            headers=rest_headers,
        )
        if rdy.status_code != 200:
            stats["errors"][f"rest_ready_{rdy.status_code}"] += 1
            return None
        stats["orders_ready"] += 1
        return order_id


async def main() -> None:
    parser = argparse.ArgumentParser(description="Tomato Live load simulator")
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--restaurants", type=int, default=10)
    parser.add_argument("--customers", type=int, default=50)
    parser.add_argument("--capacity", type=int, default=2)
    parser.add_argument("--ping-interval", type=float, default=5.0)
    parser.add_argument("--timeout", type=float, default=90.0)
    parser.add_argument(
        "--webhook-secret",
        default=os.getenv("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test"),
    )
    args = parser.parse_args()

    try:
        import httpx
    except ImportError:
        raise SystemExit("httpx is required. Run: pip install httpx")

    base_lat, base_lng = 12.9716, 77.5946
    stats: dict = {
        "orders_created": 0,
        "orders_ready": 0,
        "offers_accepted": 0,
        "offers_conflict": 0,
        "orders_delivered": 0,
        "location_pings": 0,
        "create_latencies_ms": [],
        "assigned_riders": {},
        "errors": Counter(),
    }

    limits = httpx.Limits(max_connections=200, max_keepalive_connections=100)
    async with httpx.AsyncClient(base_url=args.base_url, timeout=15.0, limits=limits) as client:
        print(
            f"Seeding {args.riders} riders, {args.restaurants} restaurants, "
            f"{args.customers} customers near ({base_lat}, {base_lng})..."
        )
        seed_resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": args.riders,
                "restaurants": args.restaurants,
                "customers": args.customers,
                "near": {"lat": base_lat, "lng": base_lng},
                "rider_capacity": args.capacity,
            },
        )
        seed_resp.raise_for_status()
        actors = seed_resp.json()
        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]

        stop_event = asyncio.Event()
        rider_tasks = [
            asyncio.create_task(
                run_rider_loop(
                    client,
                    rider,
                    base_lat,
                    base_lng,
                    stop_event,
                    stats,
                    args.ping_interval,
                )
            )
            for rider in riders
        ]

        start = time.monotonic()
        sem = asyncio.Semaphore(25)
        order_tasks = [
            asyncio.create_task(
                create_and_ready_order(
                    client,
                    customers[i % len(customers)],
                    restaurants[i % len(restaurants)],
                    args.webhook_secret,
                    base_lat,
                    base_lng,
                    sem,
                    stats,
                )
            )
            for i in range(args.orders)
        ]
        await asyncio.gather(*order_tasks)
        print(f"All {stats['orders_ready']}/{args.orders} orders moved to READY. Waiting for deliveries...")

        deadline = start + args.timeout
        while time.monotonic() < deadline and stats["orders_delivered"] < stats["orders_ready"]:
            await asyncio.sleep(1.0)
            print(
                f"  delivered={stats['orders_delivered']}/{stats['orders_ready']} "
                f"accepted={stats['offers_accepted']} pings={stats['location_pings']}",
                flush=True,
            )

        stop_event.set()
        await asyncio.gather(*rider_tasks, return_exceptions=True)
        elapsed = time.monotonic() - start

    lats = sorted(stats["create_latencies_ms"])
    p50 = lats[len(lats) // 2] if lats else 0.0
    p95 = lats[int(len(lats) * 0.95)] if lats else 0.0

    print("\n=== Tomato Live Simulation Summary ===")
    print(f"Elapsed:           {elapsed:.2f}s")
    print(f"Orders created:    {stats['orders_created']}")
    print(f"Orders READY:      {stats['orders_ready']}")
    print(f"Offers accepted:   {stats['offers_accepted']}")
    print(f"Offer conflicts:   {stats['offers_conflict']}")
    print(f"Orders delivered:  {stats['orders_delivered']}")
    print(f"Location pings:    {stats['location_pings']}")
    print(f"Create latency:    p50={p50:.1f}ms  p95={p95:.1f}ms")
    if stats["errors"]:
        print(f"Errors:            {dict(stats['errors'])}")
    else:
        print("Errors:            None")


if __name__ == "__main__":
    asyncio.run(main())
