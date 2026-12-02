import sys

from pydantic import Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict


class MockConfig(BaseSettings):
    """Runtime settings for one mock QPU process. Every field comes from the environment."""

    model_config = SettingsConfigDict(populate_by_name=True, extra="ignore")

    qubit_capacity: int = Field(..., alias="QUBIT_CAPACITY")
    max_concurrency: int = Field(..., alias="MAX_CONCURRENCY")
    latency_ms: int = Field(..., alias="LATENCY_MS")
    error_rate: float = Field(..., alias="ERROR_RATE", ge=0.0, le=1.0)
    node_id: str = Field(..., alias="NODE_ID")


def load_config() -> MockConfig:
    try:
        return MockConfig()
    except ValidationError as exc:
        missing = []
        for error in exc.errors():
            name = str(error.get("loc", ("config",))[0])
            missing.append(name)
        print(f"MockQPU configuration invalid: {', '.join(missing)}", file=sys.stderr)
        sys.exit(1)
