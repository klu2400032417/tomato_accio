import uuid
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


RoleType = Literal["customer", "restaurant", "rider", "admin"]
OrderStatusType = Literal[
    "PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"
]


# --- Auth ---
class RegisterRequest(BaseModel):
    email: str = Field(min_length=3, max_length=255)
    password: str = Field(min_length=6, max_length=128)
    role: RoleType = "customer"
    name: str = Field(default="", max_length=255)
    lat: float | None = Field(default=None, ge=-90, le=90)
    lng: float | None = Field(default=None, ge=-180, le=180)
    capacity: int = Field(default=2, ge=1, le=20)

    @field_validator("email")
    @classmethod
    def validate_email_format(cls, v: str) -> str:
        v = v.strip().lower()
        if "@" not in v or "." not in v.split("@")[-1]:
            raise ValueError("Invalid email address")
        return v


class LoginRequest(BaseModel):
    email: str
    password: str


class AuthResponse(BaseModel):
    id: uuid.UUID
    email: str
    role: RoleType
    name: str
    token: str


class UserMeResponse(BaseModel):
    id: uuid.UUID
    email: str
    role: RoleType


# --- Orders ---
class OrderItem(BaseModel):
    name: str = Field(min_length=1, max_length=200)
    quantity: int = Field(default=1, ge=1, le=100)
    price: float = Field(ge=0)


class CreateOrderRequest(BaseModel):
    restaurant_id: uuid.UUID
    customer_id: uuid.UUID | None = None
    items: list[OrderItem] = Field(default_factory=list)
    total: float | None = Field(default=None, ge=0)
    delivery_lat: float | None = Field(default=None, ge=-90, le=90)
    delivery_lng: float | None = Field(default=None, ge=-180, le=180)


class UpdateOrderStatusRequest(BaseModel):
    status: OrderStatusType
    reason: str | None = Field(default=None, max_length=500)


class OrderResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    customer_id: uuid.UUID
    restaurant_id: uuid.UUID
    rider_id: uuid.UUID | None
    status: str
    payment_status: str
    total: float
    items: list[dict[str, Any]]
    restaurant_lat: float
    restaurant_lng: float
    delivery_lat: float
    delivery_lng: float
    eta_seconds: int | None
    placed_at: datetime
    accepted_at: datetime | None
    ready_at: datetime | None
    picked_up_at: datetime | None
    delivered_at: datetime | None
    cancelled_at: datetime | None
    created_at: datetime
    updated_at: datetime


# --- Riders ---
class LocationUpdateRequest(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


class LocationUpdateResponse(BaseModel):
    rider_id: uuid.UUID
    lat: float
    lng: float
    heartbeat_ttl_seconds: int
    published_orders: int


class ActiveOfferItem(BaseModel):
    offer_id: str
    order_id: str


class RiderOffersResponse(BaseModel):
    offers: list[ActiveOfferItem]


class AcceptOfferResponse(BaseModel):
    status: str
    offer_id: uuid.UUID
    order_id: uuid.UUID
    rider_id: uuid.UUID
    active_order_count: int
    capacity: int
    eta_seconds: int | None
    is_batched: bool = False


# --- Eval ---
class GeoPoint(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


class EvalActorsRequest(BaseModel):
    riders: int = Field(default=0, ge=0, le=500)
    restaurants: int = Field(default=0, ge=0, le=200)
    customers: int = Field(default=0, ge=0, le=500)
    near: GeoPoint = Field(default_factory=lambda: GeoPoint(lat=12.9716, lng=77.5946))
    rider_capacity: int = Field(default=2, ge=1, le=20)


class EvalRiderActor(BaseModel):
    id: str
    token: str
    capacity: int


class EvalSimpleActor(BaseModel):
    id: str
    token: str


class EvalActorsResponse(BaseModel):
    riders: list[EvalRiderActor]
    restaurants: list[EvalSimpleActor]
    customers: list[EvalSimpleActor]


# --- Support ---
class SupportAskRequest(BaseModel):
    order_id: uuid.UUID
    question: str = Field(min_length=1, max_length=1000)


class DelayClassificationResponse(BaseModel):
    code: str
    reason: str
    elapsed_seconds: float | None = None


class SupportAskResponse(BaseModel):
    order_id: uuid.UUID
    answer: str
    delay_classification: DelayClassificationResponse
    data_snapshot: dict[str, Any]
    tool_calls: list[dict[str, Any]]
    provider: str
