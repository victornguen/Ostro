"""A flow whose tasks read secrets, which a core from before secrets cannot read."""

import ostro
from ostro import flow, task


@task(secrets=["warehouse", "crm"])
def extract() -> str:
    return f"{ostro.connection('crm').login} {len(ostro.secret('warehouse'))}"


@task
def load(said: str) -> None:
    del said


@flow(namespace="sales", schedule=None)
def reads_secrets() -> None:
    load(extract())
