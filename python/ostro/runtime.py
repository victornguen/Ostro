"""What a running task may ask about its own attempt: `ostro.context()`, and for the secrets it
declares: `ostro.secret()` and `ostro.connection()`.

Kept apart from the runner, which runs as `python -m ostro.runner`: as `__main__` it is a second
copy of its module, and state kept there would not be the state user code sees.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType

from .connections import Connection, parse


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
_secrets: dict[str, str] = {}


def context() -> Context:
    """The context of the running task. Raises a `LookupError` outside one."""
    if not _current:
        raise LookupError("ostro.context() is available only inside a running task")
    return _current[0]


def enter(running: Context, secrets: Mapping[str, str] = MappingProxyType({})) -> None:
    """Called by the runner once, before the task's function: a task process runs one attempt."""
    _current[:] = [running]
    _secrets.clear()
    _secrets.update(secrets)


def secret(name: str) -> str:
    """The text of a secret that the running task declares, as `@task(secrets=["crm"])`.

    The worker reads it from where its operator keeps secrets, for this attempt. Raises a
    `LookupError` outside a task, and for a name that the task does not declare."""
    if not _current:
        raise LookupError("ostro.secret() is available only inside a running task")
    if name not in _secrets:
        raise LookupError(
            f"the task does not declare the secret `{name}`: add it to the task's `secrets`, as in "
            f'@task(secrets=["{name}"])'
        )
    return _secrets[name]


def connection(name: str) -> Connection:
    """The secret of that name read as a connection: a URI or a JSON object, as Airflow reads them
    from a variable `AIRFLOW_CONN_...`. As `secret`, and it raises a `ValueError` for a secret that
    is neither."""
    text = secret(name)
    try:
        return parse(text)
    except ValueError as error:
        raise ValueError(f"the secret `{name}` is not a connection: {error}") from None
