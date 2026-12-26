"""ETA calculator using Haversine great-circle distance and average city speed.

Formula:
    distance_km = 2 * R * arcsin(sqrt(sin^2(dlat/2) + cos(lat1)*cos(lat2)*sin^2(dlng/2)))
    travel_seconds = (distance_km / average_city_speed_kmh) * 3600

Where R = 6371.0 km and default average city speed = 25.0 km/h (configurable via
AVERAGE_CITY_SPEED_KMH).

For orders not yet picked up (`READY` / `ACCEPTED` / `PLACED`):
    - If a rider is assigned and has known coordinates:
        ETA = rider -> restaurant + restaurant -> customer (+ small prep/pickup buffer)
    - Otherwise:
        ETA = restaurant -> customer (+ prep buffer)
For orders `PICKED_UP`:
    - If rider location is known:
        ETA = rider -> customer
    - Otherwise:
        ETA = restaurant -> customer
For terminal orders (`DELIVERED` / `CANCELLED`):
    - ETA = 0
"""

import math

EARTH_RADIUS_KM = 6371.0
PREP_BUFFER_SECONDS = 300  # 5 min baseline buffer while awaiting pickup


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Return great-circle distance in kilometers between two WGS84 points."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lng2 - lng1)

    a = (
        math.sin(dphi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    )
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))
    return EARTH_RADIUS_KM * c


def travel_time_seconds(distance_km: float, speed_kmh: float = 25.0) -> int:
    if distance_km <= 0:
        return 0
    safe_speed = max(speed_kmh, 1.0)
    return int(round((distance_km / safe_speed) * 3600.0))


def compute_order_eta_seconds(
    *,
    status: str,
    restaurant_lat: float,
    restaurant_lng: float,
    delivery_lat: float,
    delivery_lng: float,
    rider_lat: float | None = None,
    rider_lng: float | None = None,
    speed_kmh: float = 25.0,
) -> int:
    if status in ("DELIVERED", "CANCELLED"):
        return 0

    rest_to_cust_km = haversine_km(restaurant_lat, restaurant_lng, delivery_lat, delivery_lng)

    if status == "PICKED_UP":
        if rider_lat is not None and rider_lng is not None:
            dist = haversine_km(rider_lat, rider_lng, delivery_lat, delivery_lng)
        else:
            dist = rest_to_cust_km
        return travel_time_seconds(dist, speed_kmh)

    if rider_lat is not None and rider_lng is not None and status == "READY":
        rider_to_rest_km = haversine_km(rider_lat, rider_lng, restaurant_lat, restaurant_lng)
        return travel_time_seconds(rider_to_rest_km + rest_to_cust_km, speed_kmh) + 60

    return travel_time_seconds(rest_to_cust_km, speed_kmh) + PREP_BUFFER_SECONDS
