"""The trigger of the live tasks. Its `behaviour` says how the wait ends:

- `event`: after 3 s, with an event that carries a payload;
- `raise`: the trigger raises a TimeoutError of its own, which is not the task's timeout;
- `hang`: never, so only the task's timeout ends it;
- `success`, `skip`, `fail`: with the event that ends the task as success (with an XCom), skipped
  or failed;
- any other name: the trigger ends without an event.

This file must not contain the name of an Airflow graph (three letters) or of an Airflow data
object (five letters): the compiler's discovery, in `python/compiler/__main__.py`, would take the
file for one that defines a graph and report that it finds none.
"""

import asyncio
from datetime import datetime

from airflow.triggers.base import (
    BaseTrigger,
    TaskFailedEvent,
    TaskSkippedEvent,
    TaskSuccessEvent,
    TriggerEvent,
)

# More than one environment variable holds on Linux (128 KiB). The agent hands the trigger to the
# process that waits in a file for that reason.
PADDING_SIZE = 200_000


class Behaves(BaseTrigger):
    # `padding` is in the arguments that `serialize` gives, so the waiting process passes it back to
    # `__init__`, which has no use for it.
    def __init__(self, behaviour, padding=None):  # noqa: ARG002
        super().__init__()
        self.behaviour = behaviour

    def serialize(self):
        return "live_triggers.Behaves", {"behaviour": self.behaviour, "padding": "x" * PADDING_SIZE}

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
