"""One line when a task's body begins and one when it ends, in a file that every worker shares."""

import json
import os


def write(flow: str, run: str, task: str, event: str, t: float) -> None:
    line = json.dumps({"flow": flow, "run": run, "task": task, "event": event, "t": t}) + "\n"
    # One write on a file opened to append: lines of processes writing at once do not mix.
    fd = os.open("/stamps/stamps.jsonl", os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o666)
    try:
        os.write(fd, line.encode())
    finally:
        os.close(fd)
