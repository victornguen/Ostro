"""Tasks for the tests that run server, agent and SDK together."""

import os
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import live_triggers
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.providers.standard.sensors.time_delta import TimeDeltaSensor
from airflow.sdk import DAG, BaseOperator, PokeReturnValue, get_current_context, task

START = datetime(2026, 1, 1)


class Defers(BaseOperator):
    def __init__(self, behaviour, timeout=None, **kwargs):
        super().__init__(**kwargs)
        self.behaviour, self.timeout = behaviour, timeout

    def execute(self, context):
        context["ti"].xcom_push(key="before", value=context["ti"].start_date)
        self.defer(
            trigger=live_triggers.Behaves(self.behaviour),
            method_name="resume",
            timeout=self.timeout,
            kwargs={"exact": [2**64 - 1, 0.1 + 0.2], "when": START},
        )

    def resume(self, context, event, exact, when):
        assert exact == [2**64 - 1, 0.1 + 0.2] and when.replace(tzinfo=None) == START
        before = context["ti"].xcom_pull(task_ids=self.task_id, key="before")
        # The trigger takes 3 s. The SDK itself reads the clock twice for one start, so they are not quite equal.
        assert abs(before - context["ti"].start_date) < timedelta(seconds=2), (
            "the first start counts"
        )
        return event


with DAG("live", schedule=None, start_date=START):
    Defers(task_id="event", behaviour="event")
    Defers(task_id="trigger_raises", behaviour="raise")
    Defers(task_id="trigger_is_silent", behaviour="silent")
    Defers(task_id="trigger_times_out", behaviour="hang", timeout=timedelta(seconds=1))
    Defers(task_id="trigger_succeeds", behaviour="success")
    Defers(task_id="trigger_skips", behaviour="skip")
    Defers(task_id="trigger_fails", behaviour="fail")
    TimeDeltaSensor(task_id="standard_trigger", delta=timedelta(seconds=1), deferrable=True)

    @task(retries=1)
    def second_try():
        context = get_current_context()
        assert context["ti"].try_number == 2, "expected failure"
        return context["ti"].try_number

    @task.sensor(mode="reschedule", poke_interval=1, timeout=60)
    def second_poke():
        context = get_current_context()
        return PokeReturnValue(
            is_done=context["ti"].get_first_reschedule_date(context) is not None, xcom_value="done"
        )

    @task
    def large_xcom():
        return "x" * 70_000

    @task
    def unsupported():
        from airflow.sdk import Variable

        Variable.set("region", "south")

    @task
    def fresh_interpreter():
        return os.getpid()

    second_try(), second_poke(), large_xcom(), unsupported(), fresh_interpreter()

with DAG("ticks", schedule=None, start_date=START, params={"seconds": 1}):

    @task
    def first():
        return "from first"

    @task
    def tick(value):
        """Writes down when it is alive, so a second one at the same time would show."""
        context = get_current_context()
        end = time.time() + context["dag_run"].conf["seconds"]
        with Path(os.environ["TICKS"]).open("a", buffering=1) as file:
            while time.time() < end:
                file.write(f"{os.getpid()} {int(time.time() * 1000)}\n")
                time.sleep(0.02)
        assert context["ti"].xcom_pull(task_ids="first") == "from first"

    tick(first())

with DAG("other", schedule=None, start_date=START):

    @task
    def only():
        assert get_current_context()["dag_run"].conf == {"a": 1}

    only()

with DAG("asks", schedule=None, start_date=START):
    other = {
        "external_dag_id": "other",
        "execution_date_fn": lambda _: START.replace(tzinfo=UTC),
        "poke_interval": 1,
    }
    ExternalTaskSensor(task_id="for_a_run", **other)
    ExternalTaskSensor(
        task_id="for_a_task", external_task_id="only", failed_states=["failed"], **other
    )
    ExternalTaskSensor(task_id="deferred", external_task_id="only", deferrable=True, **other)
    ExternalTaskSensor(
        task_id="for_a_failure",
        external_task_id="only",
        allowed_states=["failed"],
        timeout=2,
        **other,
    )

with DAG("history", schedule=None, start_date=START):

    @task
    def previous():
        context = get_current_context()
        before = context["ti"].get_previous_dagrun(state="success")
        return [before and before.run_id, str(context["prev_data_interval_end_success"])]

    previous()
