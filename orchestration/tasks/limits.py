"""Work limits for task materialization, evaluation, and candidate material."""

from xgovernor_sdk.limits import optional_positive, transient_retries as transient_retries


def evaluation_ms() -> int | None:
    seconds = optional_positive("XGOVERNOR_EVALUATION_TIMEOUT_SECS")
    return None if seconds is None else seconds * 1000


def operation_ms() -> int | None:
    return optional_positive("XGOVERNOR_TASK_OPERATION_TIMEOUT_MS")


def candidate_file_bytes() -> int | None:
    return optional_positive("XGOVERNOR_CANDIDATE_FILE_MAX_BYTES")


def candidate_file_chars() -> int | None:
    return optional_positive("XGOVERNOR_CANDIDATE_FILE_MAX_CHARS")


def candidate_total_chars() -> int | None:
    return optional_positive("XGOVERNOR_CANDIDATE_MAX_CHARS")
