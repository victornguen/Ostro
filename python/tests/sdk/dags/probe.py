"""Exercises the parts of the Execution API that ordinary DAGs use."""

import time
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.standard.sensors.date_time import DateTimeSensor
from airflow.providers.standard.sensors.time_delta import TimeDeltaSensor
from airflow.sdk import DAG, BaseHook, Variable, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException

with DAG("probe", schedule=None, start_date=datetime(2026, 1, 1)):

    @task
    def produce():
        connection = BaseHook.get_connection("crm")
        assert (connection.host, connection.password) == ("crm.test", "not-a-secret")
        assert Variable.get("region") == "north"
        assert Variable.get("absent", default="fallback") == "fallback"
        return {"rows": [1, 2, 3]}

    @task
    def consume(value):
        assert value == {"rows": [1, 2, 3]}
        context = get_current_context()
        context["ti"].xcom_push(key="extra", value="pushed by hand")
        assert context["ti"].xcom_pull(task_ids="nobody", key="nothing") is None

    consume(produce())

    BashOperator(task_id="bash", bash_command="echo run={{ run_id }} try={{ ti.try_number }}")

    @task(retries=0)
    def fails():
        raise ValueError("expected failure")

    @task(retries=2, retry_delay=timedelta(seconds=30))
    def retries():
        raise ValueError("expected failure, then retry")

    @task
    def slow():
        # Long enough for a heartbeat: the tests set the interval to 1 s.
        time.sleep(3)

    @task
    def skips():
        raise AirflowSkipException("nothing to do")

    @task.branch
    def branch():
        return "left"

    branch() >> [
        BashOperator(task_id="left", bash_command="true"),
        BashOperator(task_id="right", bash_command="true"),
    ]

    DateTimeSensor(
        task_id="reschedules",
        target_time="2099-01-01T00:00:00+00:00",
        mode="reschedule",
        poke_interval=60,
    )
    TimeDeltaSensor(task_id="defers", delta=timedelta(days=36500), deferrable=True)
    TriggerDagRunOperator(task_id="triggers", trigger_dag_id="other", conf={"a": 1})

    @task
    def items():
        return ["a", "b"]

    @task
    def each(item):
        return item * 2

    @task
    def total(values):
        assert list(values) == ["aa", "bb"]

    total(each.expand(item=items()))
    fails(), retries(), slow(), skips()
