"""Runtime configuration loaded from environment variables.

Environment variables
---------------------
BP_PAGE_SIZE:           fixed page size in bytes (default 4096)
BP_MAX_CACHED_PAGES:    maximum number of distinct pages held in memory (default 4)
BP_DATA_DIR:            directory used for on-disk page files (default ./data)
BP_WRITE_DELAY_SECONDS: artificial delay injected into every disk write (default 0)
BP_WRITE_FAIL:          when "true"/"1", every disk write fails (default false)
BP_DELTA_CHECKPOINT_BYTES: journal size at which a full-page checkpoint is
                          folded into <page>.page (default 0 = one page size)
"""

from __future__ import annotations

import os
from dataclasses import dataclass


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from exc
    if value <= 0:
        raise ValueError(f"{name} must be positive, got {value}")
    return value


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number, got {raw!r}") from exc
    if value < 0:
        raise ValueError(f"{name} must be >= 0, got {value}")
    return value


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    page_size: int
    max_cached_pages: int
    data_dir: str
    write_delay_seconds: float
    write_fail: bool
    delta_checkpoint_bytes: int = 0


def load_settings() -> Settings:
    raw_checkpoint = os.environ.get("BP_DELTA_CHECKPOINT_BYTES")
    if raw_checkpoint is None or raw_checkpoint == "":
        delta_checkpoint_bytes = 0
    else:
        try:
            delta_checkpoint_bytes = int(raw_checkpoint)
        except ValueError as exc:
            raise ValueError(
                f"BP_DELTA_CHECKPOINT_BYTES must be an integer, got {raw_checkpoint!r}"
            ) from exc
        if delta_checkpoint_bytes < 0:
            raise ValueError("BP_DELTA_CHECKPOINT_BYTES must be >= 0")
    return Settings(
        page_size=_env_int("BP_PAGE_SIZE", 4096),
        max_cached_pages=_env_int("BP_MAX_CACHED_PAGES", 4),
        data_dir=os.environ.get("BP_DATA_DIR", os.path.join(os.getcwd(), "data")),
        write_delay_seconds=_env_float("BP_WRITE_DELAY_SECONDS", 0.0),
        write_fail=_env_bool("BP_WRITE_FAIL", False),
        delta_checkpoint_bytes=delta_checkpoint_bytes,
    )
