"""Run and item states, and the rule that decides how a run ends."""

from enum import StrEnum


class RunState(StrEnum):
    REQUESTED = "requested"
    RUNNING = "running"
    FINALIZING = "finalizing"
    COMPLETED = "completed"
    FAILED = "failed"


class ItemState(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


# 0.5%, written as 5 per 1,000 so that the comparison uses only integers. With floats,
# a run exactly at the limit could fall on the wrong side.
MAX_FAILED_PER_THOUSAND = 5


def is_over_failure_limit(total: int, failed: int) -> bool:
    if total <= 0:
        # A run without items is probably a broken input, so it must not pass as a success.
        raise ValueError(f"a run needs at least one item, got {total}")
    if not 0 <= failed <= total:
        raise ValueError(f"failed must be between 0 and {total}, got {failed}")
    return failed * 1000 > total * MAX_FAILED_PER_THOUSAND


def final_run_state(total: int, failed: int) -> RunState:
    if is_over_failure_limit(total, failed):
        return RunState.FAILED
    return RunState.COMPLETED
