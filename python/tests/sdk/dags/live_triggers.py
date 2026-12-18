import asyncio
from datetime import datetime

from airflow.triggers.base import (
    BaseTrigger,
    TaskFailedEvent,
    TaskSkippedEvent,
    TaskSuccessEvent,
    TriggerEvent,
)


class Behaves(BaseTrigger):
    def __init__(self, behaviour, padding=None):
        super().__init__()
        self.behaviour = behaviour

    def serialize(self):
        return "live_triggers.Behaves", {"behaviour": self.behaviour, "padding": "x" * 200_000}

    async def run(self):
        await asyncio.sleep(0.1)
        match self.behaviour:
            case "event":
                await asyncio.sleep(3)
                yield TriggerEvent({"task": self.task_instance.task_id, "at": datetime(2026, 1, 1)})
            case "raise":
                raise TimeoutError("not the timeout of the task")
            case "hang":
                await asyncio.sleep(3600)
            case "success":
                yield TaskSuccessEvent(xcoms={"return_value": [1, 2, 3]})
            case "skip":
                yield TaskSkippedEvent()
            case "fail":
                yield TaskFailedEvent()
