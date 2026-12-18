"""A DAG whose only task waits for the event that a deferred task asked for. The agent runs it in
place of Airflow's triggerer: as a task, the trigger gets connections, logs and a supervisor like
any other code of the user.
"""

import asyncio
import json
import os
import sys
import time
import traceback
from datetime import timedelta
from importlib import import_module
from pathlib import Path
from typing import Any, TypedDict, cast

from airflow.sdk import DAG, BaseOperator, Context
from airflow.sdk.bases.operator import TriggerFailureReason
from airflow.sdk.exceptions import AirflowSkipException
from airflow.sdk.serde import deserialize
from airflow.triggers.base import (
    BaseTrigger,
    TaskFailedEvent,
    TaskSkippedEvent,
    TaskSuccessEvent,
    TriggerEvent,
)
from pydantic import TypeAdapter


class WaitSpec(TypedDict):
    """What the agent writes to the file that OSTRO_WAIT names, in `Process::phase`. It is a file
    because the environment has a size limit."""

    dag_id: str
    task_id: str
    classpath: str  # of the trigger class
    trigger_kwargs: str | None  # the trigger's keyword arguments, as JSON text
    trigger_timeout: str | None  # a duration as the SDK sends it, None for no timeout
    deferred_at: float  # when the task deferred, in seconds since the epoch


FILE = Path(os.environ["OSTRO_WAIT"])
SPEC: WaitSpec = json.loads(FILE.read_text())
FILE.unlink()  # it may hold secrets, and nobody reads it again


def failure(reason: TriggerFailureReason, lines: list[str] | None) -> dict[str, Any]:
    return {"error": reason.value, "traceback": lines}


def load_trigger() -> BaseTrigger:
    # A trigger may be defined next to the user's DAG files. Airflow has put only the bundle of this
    # file on the path, and at its end; so are the others.
    bundles = json.loads(os.environ["AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST"])
    sys.path.extend(bundle["kwargs"]["path"] for bundle in bundles)
    module, _, name = SPEC["classpath"].rpartition(".")
    trigger_class = getattr(import_module(module), name)
    kwargs = cast("dict[str, Any]", deserialize(json.loads(SPEC["trigger_kwargs"] or "{}")))
    trigger: BaseTrigger = trigger_class(**kwargs)
    return trigger


def trigger_timeout_seconds() -> float | None:
    """What is left of the timeout. As in Airflow, it runs from the moment the task deferred."""
    timeout = SPEC["trigger_timeout"]
    if not timeout:
        return None
    total = TypeAdapter(timedelta).validate_python(timeout).total_seconds()
    return max(0.0, total - (time.time() - SPEC["deferred_at"]))


def reply_to(event: TriggerEvent | None) -> dict[str, Any]:
    match event:
        case None:
            return failure(
                TriggerFailureReason.TRIGGER_FAILURE, ["The trigger ended without an event"]
            )
        case TaskSuccessEvent():
            return {"end": event.xcoms or {}}
        case TaskSkippedEvent():
            raise AirflowSkipException("The trigger asked to skip the task")
        case TaskFailedEvent():
            return failure(TriggerFailureReason.TRIGGER_FAILURE, ["The trigger failed the task"])
    return {"event": event.payload}


class Wait(BaseOperator):
    """Returns {"event": payload}, {"error": reason, "traceback": lines} or {"end": xcoms}. The
    agent reads the return value as the trigger's result."""

    def execute(self, context: Context) -> dict[str, Any]:
        try:
            event, expired = asyncio.run(self.first_event(context))
        except Exception:  # noqa: BLE001 - whatever the trigger does, the agent gets the traceback
            return failure(TriggerFailureReason.TRIGGER_FAILURE, traceback.format_exc().split("\n"))
        if expired:
            return failure(TriggerFailureReason.TRIGGER_TIMEOUT, None)
        return reply_to(event)

    async def first_event(self, context: Context) -> tuple[TriggerEvent | None, bool]:
        """The trigger's first event, and whether its timeout ended the wait."""
        trigger = load_trigger()
        # The trigger is annotated with the ORM's TaskInstance, and the SDK hands it its own.
        trigger.task_instance = context["ti"]  # type: ignore[assignment]
        seconds = trigger_timeout_seconds()
        event = None
        try:
            async with asyncio.timeout(seconds) as limit:
                event = await anext(aiter(trigger.run()), None)
        except TimeoutError:
            # A trigger can raise a TimeoutError of its own: that is a failure, not the deadline.
            if not limit.expired():
                raise
        finally:
            await trigger.cleanup()
        return event, limit.expired()


with DAG(SPEC["dag_id"], schedule=None):
    Wait(task_id=SPEC["task_id"])
