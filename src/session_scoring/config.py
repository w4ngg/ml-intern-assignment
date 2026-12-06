"""Resolve project-relative paths from a checkout or a notebook working directory."""

from __future__ import annotations

import os
import math
import re
from dataclasses import asdict, dataclass
from pathlib import Path


SOURCE_MODULE_PATHS = (
    "src/session_scoring/config.py",
    "src/session_scoring/features.py",
    "src/session_scoring/sensor_features.py",
    "src/session_scoring/training_pipeline.py",
)
ROOT_MARKERS = ("ASSIGNMENT.md", "sessions_train.csv", "stream_sessions.csv")


def project_root(start: str | Path | None = None) -> Path:
    """Find the checkout without depending on a particular current directory.

    SESSION_SCORING_ROOT can override discovery. A relative override is resolved
    from the current working directory. Otherwise search the caller's directory
    and the package location, which also supports an editable installation.
    """
    configured = os.environ.get("SESSION_SCORING_ROOT")
    if configured:
        root = Path(configured).expanduser().resolve()
        if not all((root / name).is_file() for name in ROOT_MARKERS):
            raise FileNotFoundError("SESSION_SCORING_ROOT must point to the checkout root.")
        return root

    anchors = (Path(start) if start is not None else Path.cwd(), Path(__file__).parent)
    for anchor in anchors:
        anchor = anchor.expanduser().resolve()
        if anchor.is_file():
            anchor = anchor.parent
        for candidate in (anchor, *anchor.parents):
            if all((candidate / name).is_file() for name in ROOT_MARKERS):
                return candidate
    raise FileNotFoundError("Cannot find the checkout. Set SESSION_SCORING_ROOT explicitly.")


def project_path(path: str | Path, root: str | Path | None = None) -> Path:
    """Resolve a configured relative path against the checkout, preserving overrides."""
    path = Path(path).expanduser()
    if path.is_absolute():
        return path
    base = project_root() if root is None else Path(root)
    return base / path


def positive_env(name, default, integer=False):
    value = int(os.getenv(name, default)) if integer else float(os.getenv(name, default))
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be positive and finite")
    return value


def validate_run_id(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,99}", value):
        raise ValueError("RUN_ID must contain 1–100 letters, digits, underscores, dots or hyphens")
    return value


@dataclass(frozen=True)
class InputLimits:
    message_bytes: int = 1048576
    sensor_bytes: int = 262144
    ua_chars: int = 512
    permissions_chars: int = 4096

    @classmethod
    def from_env(cls):
        return cls(*(positive_env(name, default, True) for name, default in [
            ("MAX_MESSAGE_BYTES", 1048576), ("MAX_SENSOR_PAYLOAD_BYTES", 262144),
            ("MAX_UA_CHARS", 512), ("MAX_PERMISSIONS_CHARS", 4096),
        ]))


@dataclass(frozen=True)
class Settings:
    root: Path
    state_dir: Path
    output_dir: Path
    stream_path: Path
    model_path: Path
    manifest_path: Path
    mq_host: str = "rabbitmq"
    mq_port: int = 5672
    mq_user: str = "session_demo"
    mq_password: str = "session_demo_password"
    mq_queue: str = "sessions.input"
    mode: str = "immediate"
    speed: float = 10000.0
    rate: float = 100.0
    burst_size: int = 100
    burst_interval: float = 1.0
    in_flight: int = 16
    prefetch: int = 10
    queue_bytes: int = 67108864
    timeout: float = 300.0
    limits: InputLimits = InputLimits()

    @classmethod
    def from_env(cls, root=None):
        root = project_root() if root is None else Path(root).resolve()
        paths = {name: project_path(os.getenv(env, default), root) for name, env, default in [
            ("state_dir", "STATE_DIR", "state"), ("output_dir", "OUTPUT_DIR", "outputs"),
            ("stream_path", "STREAM_PATH", "stream_sessions.csv"),
            ("model_path", "MODEL_PATH", "artifacts/model.joblib"),
            ("manifest_path", "MODEL_MANIFEST_PATH", "artifacts/manifest.json"),
        ]}
        mode = os.getenv("REPLAY_MODE", "immediate")
        if mode not in {"timestamp", "fixed", "burst", "immediate"}:
            raise ValueError("Unsupported REPLAY_MODE")
        settings = cls(root=root, **paths, mode=mode,
            mq_host=os.getenv("MQ_HOST", "rabbitmq"),
            mq_port=positive_env("MQ_PORT", 5672, True),
            mq_user=os.getenv("MQ_USER", "session_demo"),
            mq_password=os.getenv("MQ_PASSWORD", "session_demo_password"),
            mq_queue=os.getenv("MQ_QUEUE", "sessions.input"),
            speed=positive_env("REPLAY_SPEED", 10000), rate=positive_env("REPLAY_RATE", 100),
            burst_size=positive_env("BURST_SIZE", 100, True),
            burst_interval=positive_env("BURST_INTERVAL_S", 1),
            in_flight=positive_env("PUBLISH_IN_FLIGHT", 16, True),
            prefetch=positive_env("PREFETCH_COUNT", 10, True),
            queue_bytes=positive_env("QUEUE_MAX_BYTES", 67108864, True),
            timeout=positive_env("WAIT_TIMEOUT_S", 300), limits=InputLimits.from_env())
        if settings.mq_port > 65535 or not all([settings.mq_host, settings.mq_user, settings.mq_password, settings.mq_queue]):
            raise ValueError("Invalid broker configuration")
        return settings

    def replay_config(self):
        return {"mode": self.mode, "speed": self.speed, "rate": self.rate,
                "burst_size": self.burst_size, "burst_interval": self.burst_interval,
                "limits": asdict(self.limits), "queue_bytes": self.queue_bytes}
