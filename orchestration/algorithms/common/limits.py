"""Host-operation and material limits used by algorithm runtimes."""

from xgovernor_sdk.limits import optional_positive, transient_retries as transient_retries

RETRY_BACKOFF_SECS = 1.0


def host_operation_ms() -> int | None:
    return optional_positive("XGOVERNOR_HOST_OPERATION_TIMEOUT_MS")


def selection_model_ms() -> int | None:
    return optional_positive("XGOVERNOR_SELECTION_MODEL_TIMEOUT_MS")


def selection_material_chars() -> int | None:
    return optional_positive("XGOVERNOR_SELECTION_MAX_CHARS")
