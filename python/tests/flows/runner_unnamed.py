"""A module that is installed where the runner host runs and that a test does not name to it."""

from ostro import task

print("runner_unnamed was imported", flush=True)


@task
def installed() -> None:
    pass
