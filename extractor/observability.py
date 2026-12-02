"""Structured observability, stage timing metrics và tích hợp Sentry tùy chọn."""

from __future__ import annotations

import json
import logging
import os
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

PROJECT_ROOT = Path(__file__).resolve().parent.parent
_SENTRY_INITIALIZED = False


def init_sentry_if_configured() -> bool:
    global _SENTRY_INITIALIZED
    if _SENTRY_INITIALIZED:
        return True
    dsn = os.getenv("SENTRY_DSN", "").strip()
    if not dsn:
        return False
    try:
        import sentry_sdk  # type: ignore

        sentry_sdk.init(
            dsn=dsn,
            traces_sample_rate=float(os.getenv("SENTRY_TRACES_SAMPLE_RATE", "0.2")),
            environment=os.getenv("PIPELINE_ENV", "local"),
        )
        _SENTRY_INITIALIZED = True
        return True
    except Exception:
        return False


def get_metrics_file() -> Path:
    raw = os.getenv("DATA_DIR", "").strip()
    base = Path(raw) if raw else (PROJECT_ROOT / "data")
    if not base.is_absolute():
        base = (PROJECT_ROOT / base).resolve()
    return base / "metrics" / "pipeline_runs.jsonl"


def record_metric(stage: str, status: str, duration_s: float, details: dict[str, Any] | None = None) -> None:
    metrics_file = get_metrics_file()
    metrics_file.parent.mkdir(parents=True, exist_ok=True)
    event = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "stage": stage,
        "status": status,
        "duration_s": round(duration_s, 3),
        "details": details or {},
    }
    with metrics_file.open("a", encoding="utf-8") as f:
        f.write(json.dumps(event, ensure_ascii=False) + "\n")


@contextmanager
def track_stage(stage: str, logger: logging.Logger | None = None) -> Iterator[dict[str, Any]]:
    init_sentry_if_configured()
    ctx: dict[str, Any] = {}
    t0 = time.perf_counter()
    try:
        yield ctx
        elapsed = time.perf_counter() - t0
        record_metric(stage, "success", elapsed, ctx)
        if logger:
            logger.info("[METRIC] stage=%s status=success duration=%.2fs %s", stage, elapsed, ctx)
    except Exception as exc:
        elapsed = time.perf_counter() - t0
        record_metric(stage, "error", elapsed, {**ctx, "error": str(exc)})
        if logger:
            logger.error("[METRIC] stage=%s status=error duration=%.2fs err=%s", stage, elapsed, exc)
        raise
