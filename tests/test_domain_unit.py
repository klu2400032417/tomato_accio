import time

import pytest

from app.core.errors import AppError
from app.core.hmac_utils import build_signature_header, verify_webhook_signature
from app.domain.batching_surge import (
    RouteSnapshot,
    compute_surge_state,
    evaluate_batch_compatibility,
    get_effective_radii_km,
    score_dispatch_candidate,
)
from app.domain.delay_classifier import classify_order_delay
from app.domain.eta import compute_order_eta_seconds, haversine_km
from app.domain.order_state_machine import validate_transition


def test_state_machine_valid_happy_path():
    validate_transition("PLACED", "ACCEPTED", "restaurant", "SUCCEEDED")
    validate_transition("ACCEPTED", "READY", "restaurant", "SUCCEEDED")
    validate_transition("READY", "PICKED_UP", "rider", "SUCCEEDED")
    validate_transition("PICKED_UP", "DELIVERED", "rider", "SUCCEEDED")


def test_state_machine_rejects_unpaid_accept():
    with pytest.raises(AppError) as exc_info:
        validate_transition("PLACED", "ACCEPTED", "restaurant", "PENDING")
    assert exc_info.value.status_code == 409
    assert exc_info.value.code == "PAYMENT_REQUIRED"


def test_state_machine_rejects_illegal_transitions():
    for src, dst, role in [
        ("PLACED", "READY", "restaurant"),
        ("PLACED", "DELIVERED", "admin"),
        ("PICKED_UP", "CANCELLED", "customer"),
        ("DELIVERED", "CANCELLED", "admin"),
        ("CANCELLED", "ACCEPTED", "restaurant"),
    ]:
        with pytest.raises(AppError) as exc_info:
            validate_transition(src, dst, role, "SUCCEEDED")
        assert exc_info.value.status_code == 409
        assert exc_info.value.code == "INVALID_STATE_TRANSITION"


def test_state_machine_enforces_roles():
    with pytest.raises(AppError) as exc_info:
        validate_transition("PLACED", "ACCEPTED", "rider", "SUCCEEDED")
    assert exc_info.value.status_code == 403

    with pytest.raises(AppError) as exc_info:
        validate_transition("READY", "PICKED_UP", "restaurant", "SUCCEEDED")
    assert exc_info.value.status_code == 403


def test_haversine_and_eta():
    dist = haversine_km(12.9716, 77.5946, 12.9816, 77.5946)
    assert 1.0 < dist < 1.2

    eta_picked_up = compute_order_eta_seconds(
        status="PICKED_UP",
        restaurant_lat=12.9716,
        restaurant_lng=77.5946,
        delivery_lat=12.9816,
        delivery_lng=77.5946,
        rider_lat=12.9766,
        rider_lng=77.5946,
        speed_kmh=25.0,
    )
    assert 60 < eta_picked_up < 120

    assert (
        compute_order_eta_seconds(
            status="DELIVERED",
            restaurant_lat=12.9716,
            restaurant_lng=77.5946,
            delivery_lat=12.9816,
            delivery_lng=77.5946,
        )
        == 0
    )


def test_hmac_webhook_verification_and_replay_protection():
    secret = "whsec_aiopen_r2_test"
    body = b'{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"abc"}}'
    now = int(time.time())

    good_sig = build_signature_header(secret, body, timestamp=now)
    ok, reason = verify_webhook_signature(secret, good_sig, body, max_skew_seconds=300, now_ts=now)
    assert ok and reason == "OK"

    # Tampered body
    ok, reason = verify_webhook_signature(
        secret, good_sig, body + b" ", max_skew_seconds=300, now_ts=now
    )
    assert not ok and reason == "INVALID_WEBHOOK_SIGNATURE"

    # Stale timestamp (replay)
    old_sig = build_signature_header(secret, body, timestamp=now - 301)
    ok, reason = verify_webhook_signature(secret, old_sig, body, max_skew_seconds=300, now_ts=now)
    assert not ok and reason == "WEBHOOK_TIMESTAMP_EXPIRED"

    # Missing header
    ok, reason = verify_webhook_signature(secret, None, body, max_skew_seconds=300, now_ts=now)
    assert not ok and reason == "MISSING_SIGNATURE"


def test_delay_classifier():
    c = classify_order_delay(
        {"status": "PLACED", "payment_status": "PENDING", "rider_id": None},
        [],
    )
    assert c.code == "PAYMENT_PENDING"

    c2 = classify_order_delay(
        {"status": "READY", "payment_status": "SUCCEEDED", "rider_id": None},
        [{"status": "EXPIRED"}],
    )
    assert c2.code == "DISPATCH_TIMEOUT"


def test_surge_state_and_radius_expansion():
    normal = compute_surge_state(2, 10)
    assert normal.level == "NORMAL" and normal.multiplier == 1.0
    assert get_effective_radii_km([2.0, 5.0, 10.0], normal) == [2.0, 5.0, 10.0]

    moderate = compute_surge_state(10, 10)
    assert moderate.level == "MODERATE" and moderate.multiplier == 1.15

    high = compute_surge_state(15, 10)
    assert high.level == "HIGH" and high.multiplier == 1.35
    assert get_effective_radii_km([2.0, 5.0, 10.0], high) == [2.0, 5.0, 10.0, 15.0]

    extreme = compute_surge_state(30, 10)
    assert extreme.level == "EXTREME" and extreme.multiplier == 1.6

    disabled = compute_surge_state(30, 10, surge_enabled=False)
    assert disabled.level == "NORMAL" and disabled.multiplier == 1.0


def test_route_batching_compatibility_and_scoring():
    order_a = RouteSnapshot(
        order_id="a",
        restaurant_lat=12.9716,
        restaurant_lng=77.5946,
        delivery_lat=12.9850,
        delivery_lng=77.6050,
    )
    # Nearby restaurant (~220m) and nearby drop-off (~300m) -> compatible
    order_b_good = RouteSnapshot(
        order_id="b",
        restaurant_lat=12.9730,
        restaurant_lng=77.5955,
        delivery_lat=12.9870,
        delivery_lng=77.6060,
    )
    # Far restaurant (~4km) and opposite direction -> incompatible
    order_c_bad = RouteSnapshot(
        order_id="c",
        restaurant_lat=13.0050,
        restaurant_lng=77.5946,
        delivery_lat=12.9400,
        delivery_lng=77.5600,
    )

    good_match = evaluate_batch_compatibility(order_a, order_b_good)
    assert good_match.compatible is True
    assert good_match.bonus_km > 0

    bad_match = evaluate_batch_compatibility(order_a, order_c_bad)
    assert bad_match.compatible is False
    assert bad_match.bonus_km == 0.0

    surge = compute_surge_state(12, 10)  # MODERATE
    batched_score = score_dispatch_candidate(
        distance_km=0.5,
        active_order_count=1,
        pending_offer_count=0,
        existing_orders=[order_a],
        new_order=order_b_good,
        surge=surge,
    )
    assert batched_score.is_batched is True
    assert batched_score.batched_with_order_id == "a"

    idle_farther_score = score_dispatch_candidate(
        distance_km=0.8,
        active_order_count=0,
        pending_offer_count=0,
        existing_orders=[],
        new_order=order_b_good,
        surge=surge,
    )
    incompatible_busy_score = score_dispatch_candidate(
        distance_km=0.5,
        active_order_count=1,
        pending_offer_count=0,
        existing_orders=[order_a],
        new_order=order_c_bad,
        surge=surge,
    )
    assert batched_score.effective_score < idle_farther_score.effective_score
    assert idle_farther_score.effective_score < incompatible_busy_score.effective_score
