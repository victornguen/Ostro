"""A DAG whose only task waits for the event that a deferred task asked for. The agent runs it in place of Airflow's
triggerer: as a task, the trigger gets connections, logs and a supervisor like any other code of the user.
"""

import asyncio
import json
import os
import traceback
from pathlib import Path

from airflow.sdk import DAG, BaseOperator

FILE = Path(os.environ["OSTRO_WAIT"])
SPEC = json.loads(FILE.read_text())
FILE.unlink()  # it may hold secrets, and nobody reads it again


class Wait(BaseOperator):
    """Returns {"event": payload}, {"error": reason, "traceback": lines} or {"end": xcoms}."""

    def execute(self, context):
        from airflow.sdk.bases.operator import TriggerFailureReason
        from airflow.sdk.exceptions import AirflowSkipException
        from airflow.triggers.base import TaskFailedEvent, TaskSkippedEvent, TaskSuccessEvent

        try:
            event, expired = asyncio.run(self.first_event(context))
        except Exception:
            return {
                "error": TriggerFailureReason.TRIGGER_FAILURE.value,
                "traceback": traceback.format_exc().split("\n"),
            }
        if expired:
            return {"error": TriggerFailureReason.TRIGGER_TIMEOUT.value, "traceback": None}
        match event:
            case None:
                return {
                    "error": TriggerFailureReason.TRIGGER_FAILURE.value,
                    "traceback": ["The trigger ended without an event"],
                }
            case TaskSuccessEvent():
                return {"end": event.xcoms or {}}
            case TaskSkippedEvent():
                raise AirflowSkipException("The trigger asked to skip the task")
            case TaskFailedEvent():
                return {
                    "error": TriggerFailureReason.TRIGGER_FAILURE.value,
                    "traceback": ["The trigger failed the task"],
                }
        return {"event": event.payload}

    async def first_event(self, context):
        from airflow.sdk.serde import deserialize
        from pydantic import TypeAdapter
        from datetime import timedelta
        from importlib import import_module

        module, _, name = SPEC["classpath"].rpartition(".")
        trigger = getattr(import_module(module), name)(
            **deserialize(json.loads(SPEC["trigger_kwargs"] or "{}"))
        )
        trigger.task_instance = context["ti"]
        timeout = SPEC["trigger_timeout"]
        seconds = (
            TypeAdapter(timedelta).validate_python(timeout).total_seconds() if timeout else None
        )
        event = None
        try:
            async with asyncio.timeout(seconds) as limit:
                event = await anext(aiter(trigger.run()), None)
        except TimeoutError:
            if not limit.expired():
                raise
        finally:
            await trigger.cleanup()
        return event, limit.expired()


with DAG(SPEC["dag_id"], schedule=None):
    Wait(task_id=SPEC["task_id"])
