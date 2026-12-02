from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    jwt_secret: str = "dev-only-change-me"
    jwt_issuer: str = "qpu-gateway"
    jwt_audience: str = "qpu-gateway-api"
    sjf_shot_threshold: int = 1000
    sjf_bonus_value: int = 5
    redis_url: str = "redis://localhost:6379/0"
    database_url: str = "postgresql://qpu:qpu@localhost:5434/qpu_gateway"
    idempotency_ttl_seconds: int = 86400
    cb_reset_ms: int = 15000
    lease_duration_ms: int = 30000


@lru_cache
def get_settings() -> Settings:
    return Settings()
