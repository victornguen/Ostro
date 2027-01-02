"""Tasks that show their secrets in every way they have, for the server's end-to-end test
(`crates/server/tests/python.rs`), which looks for them in all that the system keeps and answers.

`key` is a text of two lines, `crm` a connection whose password is written percent-encoded."""

import os
import sys
import time
from datetime import timedelta
from pathlib import Path

import ostro
from ostro import container, flow, task

LONGEST = timedelta(seconds=60)
SHOW = """echo "$1" && cat "$OSTRO_SECRETS_IN/key" "$OSTRO_SECRETS_IN/crm" && exit 3"""


@task(secrets=["key", "crm"], timeout=LONGEST)
def prints() -> str:
    """Goes on when the file that OSTRO_E2E_GO names is there."""
    key, crm = ostro.secret("key"), ostro.connection("crm")
    print("key", key, "password", crm.password, "all", ostro.secret("crm"), flush=True)
    # Over the border of two writes, which are looked at far enough apart to be two chunks.
    sys.stdout.write("half " + key[:40])
    sys.stdout.flush()
    while not Path(os.environ["OSTRO_E2E_GO"]).exists():
        time.sleep(0.05)
    print(key[40:], "whole")
    print(crm)
    return crm.login or ""


@task(secrets=["key", "crm"], timeout=LONGEST)
def raises() -> None:
    raise RuntimeError(f"refused: {ostro.connection('crm').password} and {ostro.secret('key')}")


@task(secrets=["key", "crm"], timeout=LONGEST)
def returns() -> dict[str, str]:
    return {"said": f"the password is {ostro.connection('crm').password}"}


shows = container(
    command=["sh", "-c", SHOW, "sh", "from a command"],
    inputs={},
    secrets=["key", "crm"],
    name="shows",
    timeout=LONGEST,
)


@flow(namespace="test", schedule=None)
def told() -> None:
    prints()
    raises()
    returns()
    shows()
