"""A module whose `__getattr__` says when it runs: resolving an entrypoint must not call it."""

from tests.flows.runner_tasks import echo_int


def __getattr__(name: str) -> object:
    print(f"module __getattr__ ran for {name}", flush=True)
    if name == "lazy":
        return echo_int
    raise AttributeError(name)
