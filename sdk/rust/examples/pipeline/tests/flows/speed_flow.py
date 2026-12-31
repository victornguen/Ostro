"""The flows of `src/bin/speed.rs` with tasks in Python."""

from ostro import flow, task


@task
def nothing() -> None:
    pass


@task
def squares(n: int) -> int:
    total = 0
    for i in range(1, n + 1):
        total = (total + i * i) % 1_000_000_007
    return total


@flow(namespace="speed")
def nothing_in_python() -> None:
    nothing()


@flow(namespace="speed")
def squares_in_python(n: int = 20_000_000) -> None:
    squares(n)
