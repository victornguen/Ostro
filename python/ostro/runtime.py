"""What a running task may ask about its own attempt: `ostro.context()`.

Kept apart from the runner, which runs as `python -m ostro.runner`: as `__main__` it is a second
copy of its module, and state kept there would not be the state user code sees.
"""

from collections.abc import Mapping
from dataclasses import dataclass


@dataclass(frozen=True)
class Context:
    """The attempt a task runs in.

    `attempt` counts from 1 and rises with each retry; `idempotency_key` stays the same across
    the retries of one task in one run, so a task can make an outside write safe to repeat.
    `params` are the run's parameters as JSON, not decoded.
    """

    attempt: int
    idempotency_key: str
    partition: str | None
    params: Mapping[str, object]


_current: list[Context] = []


def context() -> Context:
    """The context of the running task. Raises a `LookupError` outside one."""
    if not _current:
        raise LookupError("ostro.context() is available only inside a running task")
    return _current[0]


def enter(running: Context) -> None:
    """Called by the runner once, before the task's function: a task process runs one attempt."""
    _current[:] = [running]
