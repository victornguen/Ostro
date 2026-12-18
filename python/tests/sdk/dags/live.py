"""Tasks for the tests that run server, agent and SDK together."""

import os
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import live_triggers
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.providers.standard.sensors.time_delta import TimeDeltaSensor
from airflow.sdk import DAG, BaseOperator, PokeReturnValue, Variable, get_current_context, task

START = datetime(2026, 1, 1)
# Numbers that change if anything on the way reads and writes the trigger's JSON lossily: 2**64 - 1
# does not fit a signed 64-bit integer, and 0.1 + 0.2 is a float that needs 17 digits.
EXACT_NUMBERS = [2**64 - 1, 0.1 + 0.2]
# How often `tick` writes down that it is alive.
TICK_SECONDS = 0.02


class Defers(BaseOperator):
    def __init__(self, behaviour, timeout=None, **kwargs):
        super().__init__(**kwargs)
        self.behaviour = behaviour
        self.timeout = timeout

    def execute(self, context):
        context["ti"].xcom_push(key="before", value=context["ti"].start_date)
        self.defer(
            trigger=live_triggers.Behaves(self.behaviour),
            method_name="resume",
            timeout=self.timeout,
            kwargs={"exact": EXACT_NUMBERS, "when": START},
        )

    def resume(self, context, event, exact, when):
        assert exact == EXACT_NUMBERS
        assert when.replace(tzinfo=None) == START
        before = context["ti"].xcom_pull(task_ids=self.task_id, key="before")
        # The trigger takes 3 s. The SDK itself reads the clock twice for one start, so they are not
        # quite equal.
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
        # More than the 64 KiB that the agent accepts for one XCom: the task has to fail.
        return "x" * 70_000

    @task
    def unsupported():
        Variable.set("region", "south")

    @task
    def fresh_interpreter():
        # No test compares this pid with another yet: the run only shows that a task of mode
        # `process` ends well.
        return os.getpid()

    second_try(), second_poke(), large_xcom(), unsupported(), fresh_interpreter()

with DAG("ticks", schedule=None, start_date=START, params={"seconds": 1}):

    @task
    def first():
        return "from first"

    @task
    def tick(value):  # noqa: ARG001 - the parameter makes `tick` run after `first`
        """Writes down when it is alive, so a second one at the same time would show."""
        context = get_current_context()
        stop_at = time.time() + context["dag_run"].conf["seconds"]
        # Line by line, so that a killed task leaves no half line.
        with Path(os.environ["TICKS"]).open("a", buffering=1) as ticks_file:
            while time.time() < stop_at:
                ticks_file.write(f"{os.getpid()} {int(time.time() * 1000)}\n")
                time.sleep(TICK_SECONDS)
        assert context["ti"].xcom_pull(task_ids="first") == "from first"

    tick(first())

with DAG("other", schedule=None, start_date=START):

    @task
    def only():
        assert get_current_context()["dag_run"].conf == {"a": 1}

    only()

with DAG("asks", schedule=None, start_date=START):
    about_other_dag = {
        "external_dag_id": "other",
        "execution_date_fn": lambda _: START.replace(tzinfo=UTC),
        "poke_interval": 1,
    }
    ExternalTaskSensor(task_id="for_a_run", **about_other_dag)
    ExternalTaskSensor(
        task_id="for_a_task", external_task_id="only", failed_states=["failed"], **about_other_dag
    )
    ExternalTaskSensor(
        task_id="deferred", external_task_id="only", deferrable=True, **about_other_dag
    )
    ExternalTaskSensor(
        task_id="for_a_failure",
        external_task_id="only",
        allowed_states=["failed"],
        timeout=2,
        **about_other_dag,
    )

with DAG("history", schedule=None, start_date=START):

    @task
    def previous():
        context = get_current_context()
        before = context["ti"].get_previous_dagrun(state="success")
        return [before and before.run_id, str(context["prev_data_interval_end_success"])]

    previous()
