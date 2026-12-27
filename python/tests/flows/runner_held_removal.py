"""Holds every removal of an attempt's directory until the test lets go: a tree of many files takes
as long. The runner host imports it before the tasks' module; `runner_short` says why `__main__` is
what is patched."""

import os
import sys
import time
from pathlib import Path

running = vars(sys.modules["__main__"])
remove = running.get("_remove")


def held(directory: Path) -> object:
    agent = directory.parent.parent  # OSTRO_AGENT_DIR: the directory is in its work/
    marker = agent / "removing"
    marker.write_text(f"{os.getpid()}\n")
    while marker.exists() and not (agent / "go").exists():
        time.sleep(0.01)
    return remove(directory) if remove else None


if remove is not None:
    running["_remove"] = held
