from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from string import Template

DEFAULT_CONFIG = {
    "kafka": {"bootstrap": "${KAFKA_BOOTSTRAP}", "topic": "price-events"},
    "interval_seconds": 120,
    "bucket_seconds": 120,
    "heartbeat_hours": 24,
    "state_path": "${STATE_PATH}",
    "max_workers": 3,
    "collectors": [
        {"type": "northmart", "base_url": "${MOCK_RETAILER_URL}", "rate_per_sec": 20},
        {"type": "maplebuy", "base_url": "${MOCK_RETAILER_URL}", "rate_per_sec": 20},
        {"type": "pixelhub", "base_url": "${MOCK_RETAILER_URL}", "rate_per_sec": 10},
    ],
}

ENV_DEFAULTS = {
    "KAFKA_BOOTSTRAP": "localhost:29092",
    "MOCK_RETAILER_URL": "http://localhost:8090",
    "STATE_PATH": "collector_state.sqlite",
}


@dataclass
class Config:
    kafka_bootstrap: str
    topic: str
    interval_seconds: int
    bucket_seconds: int
    heartbeat_hours: float
    state_path: str
    max_workers: int
    collectors: list[dict] = field(default_factory=list)


def _expand(obj, env):
    if isinstance(obj, str):
        return Template(obj).safe_substitute(env)
    if isinstance(obj, list):
        return [_expand(x, env) for x in obj]
    if isinstance(obj, dict):
        return {k: _expand(v, env) for k, v in obj.items()}
    return obj


def load_config(path: str | None = None) -> Config:
    raw = DEFAULT_CONFIG
    if path:
        with open(path) as f:
            raw = json.load(f)
    env = {**ENV_DEFAULTS, **os.environ}
    c = _expand(raw, env)
    return Config(
        kafka_bootstrap=c["kafka"]["bootstrap"],
        topic=c["kafka"].get("topic", "price-events"),
        interval_seconds=int(c.get("interval_seconds", 120)),
        bucket_seconds=int(c.get("bucket_seconds", c.get("interval_seconds", 120))),
        heartbeat_hours=float(c.get("heartbeat_hours", 24)),
        state_path=c.get("state_path", ":memory:"),
        max_workers=int(c.get("max_workers", 3)),
        collectors=c.get("collectors", []),
    )
