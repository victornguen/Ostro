"""Records what Airflow's own TriggerRuleDep decides, for the Rust port to be tested against.

The rule itself is the real one. Only the rows it would read from the metadata database are stand-ins.

    cd python && uv run python -m oracle.trigger_rules > ../crates/core/tests/fixtures/trigger_rules.json
"""

import contextlib
import itertools
import json
import logging
import os
import sys
import tempfile
from unittest import mock

STATES = (None, "success", "failed", "skipped", "upstream_failed")


def main():
    home = tempfile.mkdtemp()
    os.environ |= {
        "AIRFLOW_HOME": home,
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": "sqlite:////nonexistent/airflow.db",
    }
    with contextlib.redirect_stdout(sys.stderr):
        cases = record()
    print("[\n" + ",\n".join(json.dumps(case) for case in cases) + "\n]")


def record():
    from airflow.sdk import DAG
    from airflow.providers.standard.operators.empty import EmptyOperator
    from airflow.task.trigger_rule import TriggerRule
    from airflow.ti_deps.dep_context import DepContext
    from airflow.ti_deps.deps.trigger_rule_dep import TriggerRuleDep

    logging.disable(logging.CRITICAL)
    cases = []
    for rule in TriggerRule:
        for size in (1, 2, 3):
            for setups in (0, 1) if rule is TriggerRule.ALL_DONE_SETUP_SUCCESS else (0,):
                with DAG("oracle", schedule=None):
                    ups = [EmptyOperator(task_id=f"u{n}") for n in range(size)]
                    for up in ups[:setups]:
                        up.is_setup = True
                    task = EmptyOperator(task_id="t", trigger_rule=rule)
                    for up in ups:
                        task.set_upstream(up)
                for states in itertools.combinations_with_replacement(STATES, size):
                    orders = set(itertools.permutations(states)) if setups else {states}
                    for order in sorted(orders, key=str):
                        cases.append(
                            [
                                rule.value,
                                setups,
                                list(order),
                                decide(TriggerRuleDep, DepContext, task, ups, order),
                            ]
                        )
    return cases


def decide(dep, context_type, task, ups, states):
    finished = [
        mock.Mock(task_id=up.task_id, task=up, state=state, region_index=-1, map_index=-1)
        for up, state in zip(ups, states)
        if state
    ]
    ti = mock.Mock(task=task, region_index=-1, map_index=-1)
    written = []
    ti.set_state = lambda state, session=None: written.append(state) or True
    context = mock.Mock(
        spec=context_type, flag_upstream_failed=True, wait_for_past_depends_before_skipping=False
    )
    context.ensure_finished_tis = lambda run, session: finished
    context.has_regions = lambda ti, session: False
    statuses = list(dep()._get_dep_statuses(ti, context, session=mock.Mock()))
    if written:
        return {"skipped": "skip", "upstream_failed": "upstream_failed"}[written[-1].value]
    return "run" if all(status.passed for status in statuses) else "wait"


if __name__ == "__main__":
    main()
