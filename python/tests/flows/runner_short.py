"""Shortens the runner's waits, for the tests of a store or an agent that never answers and of
a process group that does not empty. The runner host imports it before the tasks' module. The host
runs as `__main__`, a copy of `ostro.runner` that importing `ostro.runner` would not reach, so the
copy that runs is patched."""

import sys

running = sys.modules["__main__"]
if hasattr(running, "HTTP_WAIT"):
    vars(running).update(ANSWER_WAIT=0.5, HTTP_WAIT=0.5, PAUSES=(0.1, 0.1), LEFT_MARGIN=0.0)
