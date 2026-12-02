from app.config import get_settings


def test_settings_defaults_match_spec():
    settings = get_settings()
    assert settings.sjf_shot_threshold == 1000
    assert settings.sjf_bonus_value == 5
    assert settings.idempotency_ttl_seconds == 86400
    assert settings.cb_reset_ms == 15000
    assert settings.lease_duration_ms == 30000
    assert settings.redis_url == "redis://localhost:6379/0"
    assert settings.database_url == "postgresql://qpu:qpu@localhost:5434/qpu_gateway"
    assert settings.jwt_issuer == "qpu-gateway"
    assert settings.jwt_audience == "qpu-gateway-api"
