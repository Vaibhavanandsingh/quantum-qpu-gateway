import os

import pytest
from pydantic import ValidationError

from mock_qpu.config import MockConfig

_FIELDS = {
    "QUBIT_CAPACITY": "4",
    "MAX_CONCURRENCY": "1",
    "LATENCY_MS": "10",
    "ERROR_RATE": "0.0",
    "NODE_ID": "qpu-test",
}


def _clear(monkeypatch):
    for name in _FIELDS:
        monkeypatch.delenv(name, raising=False)


def test_missing_each_required_variable(monkeypatch):
    for missing in _FIELDS:
        _clear(monkeypatch)
        for name, value in _FIELDS.items():
            if name != missing:
                monkeypatch.setenv(name, value)
        with pytest.raises(ValidationError) as caught:
            MockConfig()
        rendered = str(caught.value)
        assert missing in rendered or missing.lower() in rendered.lower()


@pytest.mark.parametrize("error_rate", ["-0.01", "1.1"])
def test_error_rate_must_be_a_fraction(monkeypatch, error_rate):
    _clear(monkeypatch)
    for name, value in _FIELDS.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("ERROR_RATE", error_rate)
    with pytest.raises(ValidationError):
        MockConfig()


def test_valid_configuration_loads(monkeypatch):
    _clear(monkeypatch)
    for name, value in _FIELDS.items():
        monkeypatch.setenv(name, value)
    config = MockConfig()
    assert config.qubit_capacity == 4
    assert config.max_concurrency == 1
    assert config.latency_ms == 10
    assert config.error_rate == 0.0
    assert config.node_id == "qpu-test"
    os.environ.get("NODE_ID")
