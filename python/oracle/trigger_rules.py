"""Records what Airflow's own TriggerRuleDep decides, for the Rust port to be tested against.

The rule itself is the real one. Only the rows it would read from the metadata database are
stand-ins.

    cd python
    uv run python -m oracle.trigger_rules > ../crates/core/tests/fixtures/trigger_rules.json
"""

import contextlib
import itertools
import json
import logging
import os
import sys
import tempfile
from collections.abc import Iterator, Sequence
from enum import Enum
from typing import TYPE_CHECKING, NamedTuple
from unittest import mock

if TYPE_CHECKING:
    from airflow.providers.standard.operators.empty import EmptyOperator
    from airflow.task.trigger_rule import TriggerRule

# What an upstream task can be when the rule is asked: not finished yet, or one of the final states.
STATES = (None, "success", "failed", "skipped", "upstream_failed")
UPSTREAM_COUNTS = (1, 2, 3)
# Only this rule looks at which upstream tasks are setups, so only here does it matter which are.
SETUP_AWARE_RULE = "all_done_setup_success"


class TriggerCase(NamedTuple):
    """One fixture row. The Rust test reads the row by position, so keep the order of the fields."""

    rule: str
    setups: int  # how many of the first upstream tasks are setup tasks
    upstream_states: list[str | None]  # None is a task that has not finished
    decision: str  # "run", "wait", "skip" or "upstream_failed"


def main() -> None:
    home = tempfile.mkdtemp()
    os.environ |= {
        "AIRFLOW_HOME": home,
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": "sqlite:////nonexistent/airflow.db",
    }
    with contextlib.redirect_stdout(sys.stderr):  # Airflow prints at import time
        cases = record()
    print("[\n" + ",\n".join(json.dumps(case) for case in cases) + "\n]")


def record() -> list[TriggerCase]:
    # Airflow reads its environment when it is imported, so import only after main() has set it.
    from airflow.task.trigger_rule import TriggerRule  # noqa: PLC0415

    logging.disable(logging.CRITICAL)
    cases: list[TriggerCase] = []
    for rule in TriggerRule:
        for size in UPSTREAM_COUNTS:
            for setups in (0, 1) if rule.value == SETUP_AWARE_RULE else (0,):
                task, ups = build_task(rule, size, setups)
                cases.extend(
                    TriggerCase(rule.value, setups, list(order), decide(task, ups, order))
                    for order in state_orders(size, setups)
                )
    return cases


def state_orders(size: int, setups: int) -> Iterator[Sequence[str | None]]:
    """With setup tasks it matters which upstream has which state; otherwise only the mix does."""
    for states in itertools.combinations_with_replacement(STATES, size):
        orders = set(itertools.permutations(states)) if setups else {states}
        yield from sorted(orders, key=str)


def build_task(
    rule: "TriggerRule", size: int, setups: int
) -> tuple["EmptyOperator", list["EmptyOperator"]]:
    # Same reason as in record(): Airflow must not be imported before main() sets its environment.
    from airflow.providers.standard.operators.empty import EmptyOperator  # noqa: PLC0415
    from airflow.sdk import DAG  # noqa: PLC0415

    with DAG("oracle", schedule=None):
        ups = [EmptyOperator(task_id=f"u{n}") for n in range(size)]
        for up in ups[:setups]:
            up.is_setup = True
        task = EmptyOperator(task_id="t", trigger_rule=rule)
        for up in ups:
            task.set_upstream(up)
    return task, ups


def decide(task: "EmptyOperator", ups: list["EmptyOperator"], states: Sequence[str | None]) -> str:
    # Deferred for the same reason as in record().
    from airflow.ti_deps.dep_context import DepContext  # noqa: PLC0415
    from airflow.ti_deps.deps.trigger_rule_dep import TriggerRuleDep  # noqa: PLC0415

    finished = [
        mock.Mock(task_id=up.task_id, task=up, state=state, region_index=-1, map_index=-1)
        for up, state in zip(ups, states, strict=True)
        if state
    ]
    ti = mock.Mock(task=task, region_index=-1, map_index=-1)
    written: list[Enum] = []

    def set_state(state: Enum, *_args: object, **_kwargs: object) -> bool:
        written.append(state)
        return True

    def ensure_finished_tis(*_args: object, **_kwargs: object) -> list[mock.Mock]:
        return finished

    def has_regions(*_args: object, **_kwargs: object) -> bool:
        return False

    ti.set_state = set_state
    context = mock.Mock(
        spec=DepContext, flag_upstream_failed=True, wait_for_past_depends_before_skipping=False
    )
    context.ensure_finished_tis = ensure_finished_tis
    context.has_regions = has_regions
    statuses = list(TriggerRuleDep()._get_dep_statuses(ti, context, session=mock.Mock()))
    if written:
        return {"skipped": "skip", "upstream_failed": "upstream_failed"}[written[-1].value]
    return "run" if all(status.passed for status in statuses) else "wait"


if __name__ == "__main__":
    main()
