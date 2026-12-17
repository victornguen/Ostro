"""Runs one task attempt with the unmodified Airflow Task SDK. Reads a JSON description on stdin.

The SDK's own supervisor does the work; its Execution API calls go to the agent, not to Airflow.
"""

import json
import sys
from uuid import UUID


def run(spec):
    from airflow.sdk.api.datamodels._generated import BundleInfo, TaskInstance
    from airflow.sdk.execution_time.supervisor import supervise_task

    ti = spec["ti"]
    return supervise_task(
        ti=TaskInstance(**{**ti, "id": UUID(ti["id"]), "dag_version_id": UUID(ti["dag_version_id"])}),
        bundle_info=BundleInfo(name=spec["bundle"]),
        dag_rel_path=spec["file"],
        token=spec["token"],
        server=spec["server"],
        log_path=spec["log"],
    )


if __name__ == "__main__":
    sys.exit(run(json.load(sys.stdin)))
