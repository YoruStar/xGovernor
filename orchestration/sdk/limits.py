"""Deployment limits shared by orchestration plugins."""

import os


def optional_positive(name: str) -> int | None:
    raw = os.getenv(name)
    if raw is None:
        return None
    try:
        value = int(raw)
    except ValueError:
        raise ValueError(f"{name} must be an integer") from None
    if value <= 0:
        raise ValueError(f"{name} must be positive")
    return value


def transient_retries() -> int:
    name = "XGOVERNOR_TRANSIENT_RETRIES"
    raw = os.getenv(name)
    if raw is None:
        return 3
    if raw.isascii() and raw.isdecimal():
        digits = raw.lstrip("0") or "0"
        if len(digits) <= 10 and int(digits) < 2**32:
            return int(digits)
    raise ValueError(f"{name} must be a nonnegative 32-bit integer")
