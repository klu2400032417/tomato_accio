import random
import time
import uuid

from fastapi import APIRouter, Depends
from sqlalchemy import func
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.database import get_db
from app.core.errors import AppError
from app.core.models import Restaurant, Rider, User
from app.core.redis_client import (
    RIDERS_GEO_KEY,
    RIDERS_LAST_SEEN_KEY,
    get_redis,
    rider_heartbeat_key,
    rider_pos_key,
)
from app.core.schemas import (
    EvalActorsRequest,
    EvalActorsResponse,
    EvalRiderActor,
    EvalSimpleActor,
)
from app.core.security import create_access_token

router = APIRouter(prefix="/api/eval", tags=["eval"])

# Precomputed placeholder bcrypt hash for fast eval actor seeding (never used for login)
_EVAL_PASSWORD_HASH = "$2b$10$evalhookplaceholderhash000000000000000000000000000000"


@router.post("/actors", response_model=EvalActorsResponse)
async def seed_eval_actors(
    payload: EvalActorsRequest,
    db: AsyncSession = Depends(get_db),
) -> EvalActorsResponse:
    settings = get_settings()
    if not settings.enable_eval_hooks:
        raise AppError(404, "NOT_FOUND", "Endpoint not found")

    rng = random.Random()
    riders_out: list[EvalRiderActor] = []
    restaurants_out: list[EvalSimpleActor] = []
    customers_out: list[EvalSimpleActor] = []
    redis_riders: list[tuple[str, float, float]] = []

    batch_tag = uuid.uuid4().hex[:8]

    users_to_add: list[User] = []
    riders_to_add: list[Rider] = []
    restaurants_to_add: list[Restaurant] = []

    for i in range(payload.riders):
        rid = uuid.uuid4()
        email = f"eval-rider-{batch_tag}-{i}@tomato.local"
        # Jitter within ~500m of requested `near` point
        lat = payload.near.lat + rng.uniform(-0.004, 0.004)
        lng = payload.near.lng + rng.uniform(-0.004, 0.004)
        users_to_add.append(
            User(
                id=rid,
                email=email,
                password_hash=_EVAL_PASSWORD_HASH,
                role="rider",
                name=f"Eval Rider {i}",
            )
        )
        riders_to_add.append(
            Rider(
                id=rid,
                name=f"Eval Rider {i}",
                capacity=payload.rider_capacity,
                active_order_count=0,
                is_online=True,
                lat=lat,
                lng=lng,
                last_seen_at=func.now(),
            )
        )
        token = create_access_token(rid, "rider", email)
        riders_out.append(EvalRiderActor(id=str(rid), token=token, capacity=payload.rider_capacity))
        redis_riders.append((str(rid), lat, lng))

    for i in range(payload.restaurants):
        rest_id = uuid.uuid4()
        email = f"eval-rest-{batch_tag}-{i}@tomato.local"
        lat = payload.near.lat + rng.uniform(-0.002, 0.002)
        lng = payload.near.lng + rng.uniform(-0.002, 0.002)
        users_to_add.append(
            User(
                id=rest_id,
                email=email,
                password_hash=_EVAL_PASSWORD_HASH,
                role="restaurant",
                name=f"Eval Restaurant {i}",
            )
        )
        restaurants_to_add.append(
            Restaurant(
                id=rest_id,
                name=f"Eval Restaurant {i}",
                lat=lat,
                lng=lng,
            )
        )
        token = create_access_token(rest_id, "restaurant", email)
        restaurants_out.append(EvalSimpleActor(id=str(rest_id), token=token))

    for i in range(payload.customers):
        cid = uuid.uuid4()
        email = f"eval-cust-{batch_tag}-{i}@tomato.local"
        users_to_add.append(
            User(
                id=cid,
                email=email,
                password_hash=_EVAL_PASSWORD_HASH,
                role="customer",
                name=f"Eval Customer {i}",
            )
        )
        token = create_access_token(cid, "customer", email)
        customers_out.append(EvalSimpleActor(id=str(cid), token=token))

    # Flush parent User rows before inserting child Rider/Restaurant rows (FK constraint)
    db.add_all(users_to_add)
    await db.flush()
    db.add_all(riders_to_add)
    db.add_all(restaurants_to_add)
    await db.commit()

    # Seed created riders into Redis GEO + heartbeat + last_seen + pos so they are immediately dispatchable
    if redis_riders:
        redis = get_redis()
        now_ts = time.time()
        pipe = redis.pipeline(transaction=False)
        for rid_str, lat, lng in redis_riders:
            pipe.geoadd(RIDERS_GEO_KEY, (lng, lat, rid_str))
            pipe.set(
                rider_heartbeat_key(rid_str),
                f"{now_ts:.3f}",
                ex=settings.rider_heartbeat_ttl_seconds,
            )
            pipe.zadd(RIDERS_LAST_SEEN_KEY, {rid_str: now_ts})
            pipe.hset(
                rider_pos_key(rid_str),
                mapping={"lat": str(lat), "lng": str(lng), "ts": f"{now_ts:.3f}"},
            )
        await pipe.execute()

    return EvalActorsResponse(
        riders=riders_out,
        restaurants=restaurants_out,
        customers=customers_out,
    )
