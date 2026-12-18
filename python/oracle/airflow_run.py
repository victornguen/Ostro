"""Runs DAGs in Airflow itself. `compare_runs.py` uses this.

    python -m oracle.airflow_run BUNDLE
        makes the DAGs known to the database
    python -m oracle.airflow_run BUNDLE FILE DAG_ID LOGICAL_DATE
        runs one, prints the final states as JSON

AIRFLOW_HOME must hold a migrated SQLite database.
"""

import json
import os
import sys
from datetime import datetime
from pathlib import Path

BUNDLE_NAME = "dags-folder"


def main() -> None:
    bundle, *which = sys.argv[1:]
    output = os.dup(1)
    os.dup2(2, 1)  # only the answer goes to stdout, whatever DAGs and Airflow print
    # Airflow prints while it is imported, so import only after stdout points at stderr.
    from airflow.dag_processing.bundles.manager import DagBundlesManager  # noqa: PLC0415
    from airflow.dag_processing.dagbag import DagBag, sync_bag_to_db  # noqa: PLC0415

    file = f"{bundle}/{which[0]}" if which else bundle
    bag = DagBag(dag_folder=file, safe_mode=True, bundle_path=Path(bundle), bundle_name=BUNDLE_NAME)
    if not which:
        DagBundlesManager().sync_bundles_to_db()  # type: ignore[no-untyped-call]  # Airflow does not type it
        sync_bag_to_db(bag, BUNDLE_NAME, None)
        return
    _, dag_id, logical_date = which
    logical = datetime.fromisoformat(logical_date)
    # The bag types its DAGs as maybe serialized, which cannot run; files parsed here are SDK DAGs.
    run = bag.dags[dag_id].test(logical_date=logical)  # type: ignore[union-attr]
    states = {f"{ti.task_id}[{ti.map_index}]": str(ti.state) for ti in run.get_task_instances()}
    os.write(output, json.dumps({"state": str(run.state), "tasks": states}).encode())


if __name__ == "__main__":
    main()
