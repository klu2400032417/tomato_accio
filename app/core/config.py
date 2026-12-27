from functools import lru_cache

from pydantic import field_validator

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Database & Redis
    database_url: str = "postgresql+asyncpg://tomato:tomato@localhost:5432/tomato_live"
    redis_url: str = "redis://localhost:6379/0"

    # Auth / JWT
    jwt_secret: str = "change-me-super-secret-jwt-key-tomato-live"
    jwt_algorithm: str = "HS256"
    jwt_expire_minutes: int = 1440

    # Payment webhook HMAC
    payment_webhook_secret: str = "whsec_aiopen_r2_test"
    webhook_max_skew_seconds: int = 300

    # Eval hooks
    enable_eval_hooks: bool = True

    # Dispatch & Tracking
    offer_ttl_seconds: int = 30
    rider_heartbeat_ttl_seconds: int = 60
    dispatch_radii_km: str = "2,5,10"
    average_city_speed_kmh: float = 25.0
    dispatch_poll_interval_seconds: float = 1.0
    offline_sweep_interval_seconds: float = 10.0
    run_embedded_worker: bool = False

    # Bonus: Route-aware batching (up to 2 orders per route) & surge-aware assignment
    batching_enabled: bool = True
    batch_max_orders: int = 2
    batch_pickup_radius_km: float = 1.0
    batch_max_detour_km: float = 2.5
    batch_bonus_km: float = 1.5
    surge_enabled: bool = True
    surge_max_multiplier: float = 1.6

    # AI Support
    gemini_api_key: str = ""
    gemini_model: str = "gemini-2.0-flash"

    # Rate limiting
    rate_limit_enabled: bool = True
    rate_limit_requests: int = 3000
    rate_limit_window_seconds: int = 60

    # Misc
    log_level: str = "INFO"


    @field_validator("database_url", mode="before")
    @classmethod
    def normalize_database_url(cls, value: str) -> str:
        if isinstance(value, str):
            if value.startswith("postgres://"):
                return "postgresql+asyncpg://" + value[len("postgres://") :]
            if value.startswith("postgresql://"):
                return "postgresql+asyncpg://" + value[len("postgresql://") :]
        return value


    @property
    def parsed_dispatch_radii_km(self) -> list[float]:
        radii: list[float] = []
        for part in self.dispatch_radii_km.split(","):
            part = part.strip()
            if part:
                radii.append(float(part))
        return radii or [2.0, 5.0, 10.0]


@lru_cache
def get_settings() -> Settings:
    return Settings()
