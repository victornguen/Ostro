"""One run of one flow on this machine: `python -m ostro run`.

It compiles the flow's module and starts two programs: `ostro-server local`, the core that a cluster
runs, on a journal in memory, and one `ostro-agent`, the worker that a cluster runs. It then reads
the facts that the core commits and the files that the attempts print to, says what happens, and
ends all it started. It never imports the flow's module itself.

What keeps the ends apart:
- Each program is in a session of its own. A terminal's Ctrl-C goes to the whole foreground group,
  and a core that is interrupted with this process is gone before the worker has told it anything.
- Each is stopped by the end of its standard input, a pipe whose other end only this process holds.
  If this process is killed outright, the system closes both, and both stop by themselves.
- The worker goes first: the core has to hear how its tasks ended, and a core alone ends no task.
"""

import argparse
import contextlib
import fcntl
import json
import os
import queue
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from collections import Counter
from collections.abc import Callable, Iterator, Mapping, Sequence, Set
from dataclasses import dataclass
from pathlib import Path
from types import FrameType
from typing import IO, Any

from .compiler import ID, SECRET, too_big
from .types import render

type Fact = dict[str, Any]
type Say = Callable[[str], None]

SERVER, AGENT = "ostro-server", "ostro-agent"
BIN = "OSTRO_BIN"  # the directory of the two programs; without it they are looked for on PATH
COMMANDS = "OSTRO_COMMANDS"  # the programs a task may run: the one setting that is handed on to all
# Where the worker reads secrets, and with `env` the secrets themselves: for it alone.
SECRETS, SECRETS_DIR = "OSTRO_SECRETS", "OSTRO_SECRETS_DIR"
SECRET_SETTINGS = (SECRETS, SECRETS_DIR, "OSTRO_SECRETS_EXEC")
SECRET_VARIABLE = "OSTRO_SECRET_"
POOL = "local"  # the pool, and the name of the image and of the worker
# What the directory of a run may have: `/ostro-PID.sock` goes in it, and the path of a socket has
# at most 103 bytes on macOS and 107 on Linux.
LONGEST_DIRECTORY = 84
TURN = 0.05  # seconds between two looks at the attempts' files
PIECE = 1 << 16  # bytes read of a file at once
SHOWN = 200  # characters of a value
TAIL = 20  # lines of a program's log in a message
QUIET = 30.0  # seconds without anything running, before that is said
# Seconds. A stopping worker gives its tasks 10 s, then kills them, and waits up to 10 s for its
# disk. The core may take three times 5 s.
COMPILER_WAIT, WORKER_WAIT, CORE_WAIT, KILL_WAIT = 5.0, 40.0, 20.0, 15.0
SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP, signal.SIGQUIT)
SUCCEEDED, FAILED, REFUSED, CANCELLED = 0, 1, 2, 130  # exit statuses

HELP = """Runs one flow once on this machine, with the core and the worker that a cluster runs, and
needs neither Postgres nor object storage. What the tasks do is real: they write where they write.
Nothing of the run is kept."""
MORE = f"""It needs the programs {SERVER} and {AGENT}, in the directory that {BIN} names or on PATH.
Command tasks run only programs that {COMMANDS} lists, as on a worker. Of your OSTRO_* variables the
tasks get no other; those they see are the settings of this run's own worker. The secrets that tasks
declare are read where {SECRETS} says, as on a worker, and without it a flow that declares any is
not run; its other settings, {SECRETS}_* and {SECRET_VARIABLE}*, count too. Unlike a cluster's log,
this command shows what a task prints as it is, a secret too. There is one worker, which runs up to
16 tasks at once.
Exit status: 0 the run succeeded, 1 it failed, 2 there was no run or it could not be followed to its
end, 130 it was cancelled, by Ctrl-C, Ctrl-\\, SIGTERM or SIGHUP."""


class LocalError(Exception):
    """There was no run, or it could not be followed to its end. The text is for the developer."""


class _InterruptedError(Exception):
    """A signal came, or the time was up, before there was a run to cancel."""


@dataclass(frozen=True)
class Ended:
    """A run that is over, with nothing of it left on this machine."""

    end: str  # "succeeded", "failed" or "cancelled"
    facts: list[Fact]  # everything the core committed, in order
    tasks: list[str]  # the tasks' ids: a fact names a task by its place in this list
    late: bool = False  # the time limit asked for its end, not a signal


def execute(  # noqa: PLR0913 - what a run is, and who hears of it
    module: str,
    flow: str,
    params: Mapping[str, object],
    partition: str | None,
    say: Say,
    *,
    texts: Mapping[str, str] | None = None,
    raw: Say | None = None,
    limit: float | None = None,
    path: Sequence[str] = (),
    secrets: Mapping[str, str] | None = None,
    again: bool = False,
    stored: Callable[[Path, list[Fact]], None] | None = None,
) -> Ended:
    """Runs `flow` of `module` once with `params`, JSON values, and gives how it ended.

    `texts` are more parameters, as text to be read by their declared types; they win over
    `params`. `say` gets every line for people, `raw` every line of the core, as it wrote it. The
    lines for people have the values of `texts`, but of `params` only the names.

    It raises a `LocalError` if there was no run or it could not be followed, and whatever `say` or
    `raw` raises. However it ends, the programs it started are gone by then, and what the tasks
    started, but for a process that left its task's group when the worker died. In the main thread
    it takes `SIGNALS` meanwhile, each of which cancels the run: the end is then "cancelled", and no
    `KeyboardInterrupt` is raised, nor an `OSError` of `say` or `raw`, as a terminal that is closed
    takes the output with it. In another thread it takes no signal.

    `limit` cancels the run after so many seconds, compiling included, as a signal does, but in any
    thread; `Ended.late` then says so. It bounds the run and not the call, which still waits for the
    tasks to end: up to 10 s for one that ignores being told to, a few minutes if the worker and the
    core have to be killed too, and for ever if `say` or `raw` never returns. A limit that passes
    once the run has ended changes nothing.
    `path` are the directories where the compiler and the worker look for modules first, after the
    current one: their PYTHONPATH, in place of the developer's.
    `secrets` are all that the flow's namespace has, by name, and the settings for secrets in the
    environment then count for nothing. Without it the worker reads them as those say.
    With `again` the first signal is raised again once nothing of the run is left, so that it does
    what it does without this function, and this function returns only if that lets it.
    `stored` is called once, when the run has ended and before anything is stopped or removed, with
    the directory where the worker keeps the values by reference and the facts. It is not called for
    a run that was not followed to its end. What it raises comes out once nothing of the run is
    left."""
    with _Signals(limit, again) as signals:
        programs = _program(SERVER), _program(AGENT)
        directory = _directory()
        run = _Run(directory, say, raw, signals)
        run.hidden = params.keys() - (texts or {}).keys()
        run.modules = {"PYTHONPATH": os.pathsep.join(path)} if path else {}
        run.secrets = secrets
        try:
            ir = run.compile(module, flow)
            values = {**params, **_read(ir, texts or {})}
            if secrets is None and not os.environ.get(SECRETS):
                _without_secrets(ir)
            for note in _notes(ir, values, partition):
                run.say(f"note: {note}")
            run.start(programs, module, ir, values, partition)
            run.follow()
            if stored is not None and run.story.end is not None:
                stored(directory / "a" / "objects", run.facts)
        except _InterruptedError:
            pass
        except OSError as error:
            if error is not run.broken:
                raise
        finally:
            run.close()
        if not (signals.count and isinstance(run.broken, OSError)):
            run.check()
        # Without its end among the facts it was not waited for, which only a signal or the limit
        # brings about.
        return Ended(run.story.end or "cancelled", run.facts, run.story.tasks, signals.late)


class _Signals:
    """Counts the signals that ask to stop, instead of letting them end this process or raise in the
    middle of a clean-up. One that is ignored, as under `nohup`, stays ignored. A time limit asks
    once, and with `again` the first signal is raised again at the end."""

    def __init__(self, limit: float | None = None, again: bool = False) -> None:
        self.count = 0
        self.why: str | None = None  # what `asked` found first
        self.late = False  # that was the limit
        self._limit, self._again = limit, again
        self._began = time.monotonic()
        self._first: int | None = None
        self._before: dict[signal.Signals, Any] = {}

    def _heard(self, number: int, _frame: FrameType | None) -> None:
        self.count += 1
        if self._first is None:
            self._first = number

    def asked(self) -> str | None:
        """Why the run is to be cancelled, if it is. Only what waits for the run may ask: a limit
        that passes during the clean-up of a run that has ended must not make it a cancelled one."""
        if self.why is None:
            if self.count:
                self.why = "interrupted"
            elif self._limit is not None and time.monotonic() - self._began >= self._limit:
                self.why, self.late = f"not over in {self._limit:g} s", True
        return self.why

    def __enter__(self) -> "_Signals":
        if threading.current_thread() is threading.main_thread():
            for number in SIGNALS:
                before = signal.getsignal(number)
                if before not in (signal.SIG_IGN, None):
                    self._before[number] = before
                    signal.signal(number, self._heard)
        return self

    def __exit__(self, *_: object) -> None:
        for number, before in self._before.items():
            signal.signal(number, before)
        if self._again and self._first is not None:
            signal.raise_signal(self._first)


def _program(name: str) -> str:
    directory = os.environ.get(BIN)
    if (found := shutil.which(name, path=directory or None)) is not None:
        return found
    where = f"in {directory}, which {BIN} names" if directory else "on PATH"
    raise LocalError(
        f"`{name}` is not {where}: build it in the Ostro repository with "
        f"`cargo build -p {SERVER} -p {AGENT}`, and set {BIN} to its `target/debug`"
    )


def _directory() -> Path:
    """A new directory that only this user can enter, by its path without links."""
    try:
        parent = Path(tempfile.gettempdir()).resolve()
        directory = Path(tempfile.mkdtemp(prefix="ostro-", dir=parent))
    except OSError as error:
        raise LocalError(f"cannot make a directory for the run: {error}") from error
    if len(os.fsencode(directory)) > LONGEST_DIRECTORY or "," in str(directory):
        directory.rmdir()
        raise LocalError(
            f"the temporary directory {parent} cannot hold the run's socket: its path is too long "
            "or has a comma in it. Set TMPDIR to another one, such as /tmp"
        )
    return directory


def _environment(ours: Mapping[str, str]) -> dict[str, str]:
    """The developer's own, but for the settings of a worker or a server that may be in it: with
    those of object storage, say, a local run could write over the logs of a real one."""
    kept = {
        name: value
        for name, value in os.environ.items()
        if not name.startswith("OSTRO_") or name == COMMANDS
    }
    return {**kept, **ours}


def _read(ir: Fact, texts: Mapping[str, str]) -> dict[str, object]:
    return {name: _value(ir["params"].get(name), name, text) for name, text in texts.items()}


def _value(declared: Fact | None, name: str, text: str) -> object:
    """What `text` stands for in a parameter of this type. Text, dates, times and decimals are
    strings in JSON, so they need no quotes here; anything else is JSON, such as `3` or `[1, 2]`."""
    kind: Fact = declared["type"] if declared else {}
    if kind.get("kind") == "optional":
        if text == "null":
            return None
        kind = kind["of"]
    if kind.get("kind") in ("str", "date", "datetime", "decimal") or text in kind.get("values", []):
        return text
    try:
        return json.loads(text)
    except ValueError:
        if declared is None:
            return text
        raise LocalError(
            f"parameter `{name}`: `{text}` is not JSON, and the parameter is {render(kind)}"
        ) from None


def _notes(ir: Fact, params: Mapping[str, object], partition: str | None) -> Iterator[str]:
    """What a developer may not expect, or would not notice."""
    yield "every feature of the core is on here; a cluster may have fewer"
    if unknown := [name for name in params if name not in ir["params"]]:
        yield f"`{ir['id']}` declares no parameter {', '.join(f'`{name}`' for name in unknown)}"
    if partition is not None and params:
        yield "on a cluster a scheduled run gets the defaults of the parameters, not these"
    if partition is None and ir["schedule"] is not None:
        yield (
            f"`{ir['id']}` has a schedule. A run started by hand, as this one, has no partition; "
            "--partition gives it one"
        )


def _without_secrets(ir: Fact) -> None:
    """Refuses a flow with secrets: the run's worker would not take its tasks, which would wait for
    ever."""
    if names := [f"`{task['id']}`" for task in ir["tasks"] if task.get("secrets")]:
        raise LocalError(
            f"`{ir['id']}` declares secrets, in the task{'s' * (len(names) > 1)} "
            f"{', '.join(names)}, and {SECRETS} is not set: it says where the worker reads them "
            f"(`env`, `file` or `exec`; {AGENT} --help has what each needs)"
        )


def _not_compiled(module: str, said: list[str]) -> str:
    parts = module.split(".")
    names = [".".join(parts[: n + 1]) for n in range(len(parts))]
    if said and said[-1] in [f"ModuleNotFoundError: No module named '{name}'" for name in names]:
        return (
            f"there is no module `{module}` in this directory, on PYTHONPATH or among the packages "
            f"of {sys.executable}"
        )
    return f"`{module}` does not compile:\n" + "\n".join(said)


class _Tail:
    """A file that another process adds to, read as lines, a piece at a time. A last line without
    its end is held back until the file is drained."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self._at = 0
        self._held = b""

    def read(self) -> list[str]:
        """The lines in the next piece. A file that is not there has none: an attempt that was
        refused never makes its own."""
        lines: list[bytes] = []
        try:
            with self.path.open("rb") as file:
                # On Linux a task can empty its file, with `> /dev/stderr` in a shell.
                if os.fstat(file.fileno()).st_size < self._at:
                    lines, self._at, self._held = [self._held] if self._held else [], 0, b""
                file.seek(self._at)
                piece = file.read(PIECE)
        except OSError:
            return []
        self._at += len(piece)
        *whole, self._held = (self._held + piece).split(b"\n")
        lines += whole
        if len(self._held) >= PIECE:
            lines.append(self._held)
            self._held = b""
        return [line.decode(errors="replace") for line in lines]

    def drain(self) -> Iterator[str]:
        """The rest, as far as the file goes now: whatever still writes to it cannot keep this from
        ending."""
        with contextlib.suppress(OSError):
            for _ in range(self.path.stat().st_size // PIECE + 1):
                yield from self.read()
        if self._held:
            yield self._held.decode(errors="replace")
            self._held = b""


class _Story:
    """The facts of one run in words, a line for each one that a developer wants to know of."""

    def __init__(self, tasks: list[str], hidden: Set[str] = frozenset()) -> None:
        self.tasks = tasks
        self._hidden = hidden  # the parameters whose values are not said
        self.end: str | None = None
        self.states: dict[int, str] = {}
        self.attempts: dict[int, int] = {}
        self._since: dict[int, int] = {}  # when the running attempts started, by the core's clock
        self._began = 0

    def line(self, fact: Fact) -> str | None:
        kind = fact["kind"]
        if kind in _QUIET_KINDS:
            return None
        # One that a newer core writes is named, not hidden.
        return _LINES[kind](self, fact) if kind in _LINES else f"({kind})"

    def name(self, task: int) -> str:
        attempt = self.attempts.get(task)
        return self.tasks[task] + (f"#{attempt}" if attempt else "")

    def waiting(self) -> str | None:
        """A task that could run, if none runs or waits for its next attempt."""
        if {"running", "retry", "cancelling"} & set(self.states.values()):
            return None
        ready = (task for task, state in self.states.items() if state in ("ready", "assigned"))
        return next((self.tasks[task] for task in ready), None)

    def _over(self, fact: Fact, state: str) -> str:
        """`NAME STATE after TIME`; without the time if the attempt never ran."""
        task = fact["token"]["task"] if "token" in fact else fact["task"]
        self.states[task] = state
        since = self._since.pop(task, None)
        spent = "" if since is None else f" after {_span(fact['at'] - since)}"
        return f"{self.name(task)} {state}{spent}"

    def _again(self, fact: Fact) -> str:
        if fact["retry_at"] is None:
            return ""
        self.states[fact["task"]] = "retry"
        wait = fact["retry_at"] - fact["at"]
        return f"; attempt {self.attempts.get(fact['task'], 0) + 1} " + (
            f"in {_span(wait)}" if wait > 0 else "follows at once"
        )

    def _created(self, fact: Fact) -> str:
        self._began = fact["at"]
        given = [
            f"{name} (not shown)" if name in self._hidden else f"{name}={_short(value)}"
            for name, value in fact["params"].items()
        ]
        partition = fact["partition"]
        return f"run of {fact['flow']} ({fact['key']}): {', '.join(given) or 'no parameters'}; " + (
            f"partition {partition}" if partition is not None else "no partition"
        )

    def _ready(self, fact: Fact) -> None:
        self.states[fact["task"]] = "ready"

    def _assigned(self, fact: Fact) -> None:
        token = fact["token"]
        self.states[token["task"]] = "assigned"
        self.attempts[token["task"]] = token["attempt"]

    def _abandoned(self, fact: Fact) -> str:
        self.states[fact["task"]] = "ready"
        return f"{self.name(fact['task'])} did not start in time, and is given to the worker again"

    def _running(self, fact: Fact) -> str:
        self.states[fact["task"]] = "running"
        self._since[fact["task"]] = fact["at"]
        return f"{self.name(fact['task'])} started"

    def _succeeded(self, fact: Fact) -> str:
        line, outputs = self._over(fact, "succeeded"), fact["outputs"]
        values = [_said(output["value"]) for output in outputs]
        return line + (f": {', '.join(values)}" if values else "")

    def _failed(self, fact: Fact) -> str:
        line = self._over(fact, "failed")
        # Not the task's own doing: it costs none of the attempts its author allowed.
        line += " (the worker's failure, not the task's)" if fact["cause"] == "infra" else ""
        # A reason may have several lines, and what the task printed has them as they were.
        reason = " ".join((fact.get("reason") or "no reason given").split())
        return f"{line}: {reason}{self._again(fact)}"

    def _suspected(self, fact: Fact) -> str:
        return f"{self._over(fact, 'failed')}: the worker stopped renewing it{self._again(fact)}"

    def _skipped(self, fact: Fact) -> str:
        self.states[fact["task"]] = "skipped"
        return f"{self.name(fact['task'])} skipped: {_SKIPPED.get(fact['reason'], fact['reason'])}"

    def _cancelling(self, fact: Fact) -> str:
        self.states[fact["task"]] = "cancelling"
        return f"{self.name(fact['task'])} is being stopped"

    def _cancelled(self, fact: Fact) -> str:
        return self._over(fact, "cancelled")

    def _run_cancelling(self, _fact: Fact) -> str:
        return "the run is being cancelled"

    def _finished(self, fact: Fact) -> str:
        self.end = fact["end"]
        counts = Counter(self.states.values())
        said = ", ".join(f"{count} {state}" for state, count in counts.items())
        return f"run {self.end} after {_span(fact['at'] - self._began)}: {said}"


_LINES: dict[str, Callable[[_Story, Fact], str | None]] = {
    "run_created": _Story._created,
    "task_ready": _Story._ready,
    "task_assigned": _Story._assigned,
    "assignment_abandoned": _Story._abandoned,
    "task_running": _Story._running,
    "task_succeeded": _Story._succeeded,
    "task_failed": _Story._failed,
    "attempt_suspected": _Story._suspected,
    "task_skipped": _Story._skipped,
    "task_cancelling": _Story._cancelling,
    "task_cancelled": _Story._cancelled,
    "run_cancelling": _Story._run_cancelling,
    "run_finished": _Story._finished,
}
# How the core is set up before the run, and that the run it created starts.
_QUIET_KINDS = {"feature_enabled", "limit_set", "flow_registered", "flow_activated", "run_started"}
_SKIPPED = {
    "upstream_failed": "a task before it did not succeed",
    "not_taken": "the tasks before it do not meet its rule",
}


def _span(ms: int) -> str:
    seconds = ms / 1000
    if seconds < 60:  # noqa: PLR2004 - a minute
        return f"{seconds:.2f} s"
    minutes, rest = divmod(round(seconds), 60)
    return f"{minutes} min" + (f" {rest} s" if rest else "")


def _said(value: Fact) -> str:
    if "ref" in value:
        return f"a reference to {value['ref']['size']} bytes"
    return _short(value["inline"])


def _short(value: object) -> str:
    text = json.dumps(value, ensure_ascii=False)
    if len(text) <= SHOWN:
        return text
    return f"{text[:SHOWN]}... ({len(text)} characters, all of them with --json)"


# A task's output could otherwise move the cursor and write over a line of the command's own.
_CONTROLS = {
    code: chr(code).encode("unicode_escape").decode()
    for code in [*range(32), *range(127, 160)]
    if chr(code) != "\t"
}


class _Run:
    """What is started for one run, and is ended with it."""

    def __init__(self, directory: Path, say: Say, raw: Say | None, signals: _Signals) -> None:
        self.facts: list[Fact] = []
        self.story = _Story([])
        self._directory = directory
        self._say, self._raw = say, raw
        self._signals = signals
        self.hidden: Set[str] = frozenset()  # the parameters whose values are not said
        self.modules: Mapping[str, str] = {}  # the setting by which the children find modules
        self.secrets: Mapping[str, str] | None = None  # None: as the environment says
        self.broken: BaseException | None = None  # what `say` or `raw` raised
        self._core: subprocess.Popen[bytes] | None = None
        self._worker: subprocess.Popen[bytes] | None = None
        self._lines: queue.Queue[bytes | None] = queue.Queue()
        self._reader: threading.Thread | None = None
        self._over = False  # the core's output has ended
        self._runner = _Tail(directory / "a" / "processes")
        self._current: dict[int, _Tail] = {}  # by task, the file of its latest attempt
        self._tails: list[tuple[str, _Tail]] = []  # of every attempt, with its name

    # What it says.

    def say(self, line: str) -> None:
        self._give(self._say, line.translate(_CONTROLS))

    def _give(self, to: Say, line: str) -> None:
        """An error of the caller's own function waits until it is asked for: raised here, it could
        break off a clean-up."""
        if self.broken is None:
            try:
                to(line)
            except BaseException as error:  # noqa: BLE001 - raised again by `check`
                self.broken = error

    def check(self) -> None:
        if self.broken is not None:
            raise self.broken

    def _show(self, name: str, lines: Iterator[str] | list[str]) -> None:
        for line in lines:
            if self._signals.count > 1 or self.broken is not None:
                return  # whoever asks twice does not want to read the rest of a long file
            self.say(f"{name} | {line}")

    # Before the run.

    def compile(self, module: str, flow: str) -> Fact:
        out, log = self._directory / "ir", self._directory / "compile.log"
        argv = [sys.executable, "-m", "ostro", "compile"]
        argv += ["--image", POOL, "--pool", POOL, "--out", str(out), "--", module]
        with log.open("wb") as output:
            child = _start(
                argv, self.modules, stdin=subprocess.DEVNULL, stdout=output, stderr=output
            )
        try:
            while child.poll() is None:
                self._not_interrupted()
                time.sleep(TURN)
        except _InterruptedError:
            if self._signals.late:  # else nothing would tell that it is the import that hangs
                self.say(f"{self._signals.why}: `{module}` was still being imported and compiled")
            raise
        finally:
            _end(child, 0, COMPILER_WAIT)
        said = _Tail(log).drain()
        if child.returncode != 0:
            raise LocalError(_not_compiled(module, list(said)))
        self._show("compile", said)
        flows = sorted(path.stem for path in out.glob("*.json") if path.stem != "limits")
        if flow not in flows:
            raise LocalError(f"`{module}` has no flow `{flow}`: it has {', '.join(flows)}")
        ir: Fact = json.loads((out / f"{flow}.json").read_text())
        return ir

    def start(
        self,
        programs: tuple[str, str],
        module: str,
        ir: Fact,
        params: Mapping[str, object],
        partition: str | None,
    ) -> None:
        self._not_interrupted()
        self.story = _Story([task["id"] for task in ir["tasks"]], self.hidden)
        request = self._directory / "request.json"
        try:
            text = json.dumps({"params": params, "partition": partition}, allow_nan=False)
        except (TypeError, ValueError) as error:
            raise LocalError(f"the parameters are not JSON: {error}") from error
        if too_big(params):
            raise LocalError("a parameter holds an integer outside the 64-bit signed range")
        request.write_text(text)

        server, agent = programs
        argv = [server, "local", str(self._directory / "ir"), ir["id"], str(request)]
        with (self._directory / "core.log").open("wb") as log:
            # A trace of its own calls would make a page of a refusal.
            settings = {"RUST_LIB_BACKTRACE": "0"}
            self._core = _start(
                argv, settings, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log
            )
        assert self._core.stdout is not None
        self._reader = threading.Thread(target=self._read, args=[self._core.stdout], daemon=True)
        self._reader.start()
        settings = {
            "OSTRO_AGENT": POOL,
            "OSTRO_AGENT_DIR": str(self._directory / "a"),
            "OSTRO_SERVERS": self._listening(),
            "OSTRO_POOL": POOL,
            "OSTRO_KEEP_LOGS": "yes",
            "OSTRO_STOP_WITH_STDIN": "yes",
            "OSTRO_LOCAL_STORAGE": "yes",
            **self._secrets(str(ir["namespace"])),
            **self.modules,
        }
        argv = [agent, sys.executable, "-m", "ostro.runner", module]
        with (self._directory / "worker.log").open("wb") as log:
            self._worker = _start(
                argv, settings, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=log
            )

    def _secrets(self, namespace: str) -> dict[str, str]:
        """The worker's settings for secrets. Those that were given become files for it, which go
        with the run."""
        if self.secrets is None:
            return {
                name: value
                for name, value in os.environ.items()
                if name in SECRET_SETTINGS or name.startswith(SECRET_VARIABLE)
            }
        directory = self._directory / "secrets"
        # One that is no name of a directory holds no secrets, and the core refuses a task that
        # declares any there.
        space = directory / (namespace if ID.fullmatch(namespace) else "none")
        space.mkdir(parents=True)
        for name, text in self.secrets.items():
            if not SECRET.fullmatch(name):
                raise LocalError(
                    f"`{name}` is not the name of a secret: it is 1 to 64 of a-z, 0-9, `_` and "
                    "`-`, and starts with a letter"
                )
            # The worker leaves out one line end.
            (space / name).write_bytes(text.encode() + b"\n")
        return {SECRETS: "file", SECRETS_DIR: str(directory)}

    def _not_interrupted(self) -> None:
        self.check()
        if self._signals.asked():
            raise _InterruptedError

    def _read(self, output: IO[bytes]) -> None:
        with output:
            for line in output:
                self._lines.put(line)
        self._lines.put(None)

    def _listening(self) -> str:
        """The address for the worker, once the core says it: by then the run exists."""
        while True:
            self._not_interrupted()
            with contextlib.suppress(queue.Empty):
                line = self._lines.get(timeout=TURN)
                if line is None:
                    self._over = True
                    raise LocalError(self._refusal())
                return str(json.loads(line)["listening"])

    def _refusal(self) -> str:
        """Why the core made no run, in its own words and on one line."""
        log = (self._directory / "core.log").read_text(errors="replace")
        _, *errors = re.split(r"^Error: ", log, flags=re.MULTILINE)
        if not errors:
            return "\n".join(["the core ended. Its log ends with", *self._last("core.log")])
        lines = (re.sub(r"^\d+: ", "", line.strip()) for line in errors[-1].splitlines())
        reason = ": ".join(line for line in lines if line and line != "Caused by:")
        # It says to compile elsewhere, which here means another place for the run's directory.
        above = [str(parent) for parent in self._directory.parents]
        if any(f"{parent}{after}" in reason for parent in above[:-1] for after in (" ", ",")):
            reason += ". The run's directory is made in the temporary one: set TMPDIR to another"
        return reason

    # The run.

    def follow(self) -> None:
        """Until the run has ended, or, once it is cancelled, until that takes too long."""
        cancelled, quiet_since = 0.0, time.monotonic()
        while self.story.end is None:
            self._turn(TURN)
            self.check()
            now = time.monotonic()
            if self.story.end is not None:
                break
            if not cancelled and (why := self._signals.asked()):
                cancelled = now
                self.say(f"{why}: cancelling the run, and waiting for its tasks to end")
                self._tell_core(b"cancel\n")
            if cancelled and (self._signals.count > 1 or now - cancelled > WORKER_WAIT):
                self.say("not waiting for the run's end")
                return
            self._check_programs()
            if self.story.waiting() is None:
                quiet_since = now
            elif now - quiet_since > QUIET:
                quiet_since = float("inf")  # once
                self.say(
                    f"nothing has run for {QUIET:g} s: `{self.story.waiting()}` is ready, but the "
                    "worker has not started it. Its log ends with"
                )
                self._show("worker", self._last("worker.log"))

    def _turn(self, wait: float) -> None:
        """Hands on what the core has said by now, waiting for something at most `wait`, and what
        the running attempts and the runner have printed."""
        with contextlib.suppress(queue.Empty):
            line = self._lines.get(timeout=wait) if wait else self._lines.get_nowait()
            while True:
                if line is None:
                    self._over = True
                # Else cut off, as the core was killed, or where it listens, which a signal kept
                # `_listening` from reading.
                elif line.endswith(b"\n") and "fact" in (said := json.loads(line)):
                    self._hand_on(line)
                    self._hear(said["fact"])
                line = self._lines.get_nowait()
        self._show("runner", self._runner.read())
        for task, state in self.story.states.items():
            if state in ("running", "cancelling") and task in self._current:
                self._show(self.story.name(task), self._current[task].read())

    def _hand_on(self, line: bytes) -> None:
        if self._raw is not None:
            self._give(self._raw, line.decode().removesuffix("\n"))

    def _hear(self, fact: Fact) -> None:
        self.facts.append(fact)
        kind, task = fact["kind"], fact.get("task", fact.get("token", {}).get("task"))
        if kind in _ENDS and task in self._current:
            # The worker ended the attempt's processes before it told: its file is whole.
            self._show(self.story.name(task), self._current[task].drain())
        line = self.story.line(fact)
        if kind == "task_assigned":
            token = fact["token"]
            name = "_".join(str(token[part]) for part in ("run", "task", "attempt", "nonce"))
            self._current[task] = _Tail(self._directory / "a" / "logs" / name)
            self._tails.append((self.story.name(task), self._current[task]))
        if line is not None:
            self.say(line)

    def _tell_core(self, line: bytes) -> None:
        assert self._core is not None and self._core.stdin is not None
        with contextlib.suppress(OSError):  # it is gone, which the next look at it finds
            self._core.stdin.write(line)
            self._core.stdin.flush()

    def _check_programs(self) -> None:
        assert self._worker is not None
        if self._over:
            self._lost("core", "core.log")
        if self._worker.poll() is not None:
            self._show("runner", self._runner.drain())
            self._lost("worker", "worker.log")

    def _lost(self, what: str, log: str) -> None:
        last = "\n".join(self._last(log))
        raise LocalError(f"the {what} ended before the run did. Its log ends with\n{last}")

    def _last(self, log: str) -> list[str]:
        with contextlib.suppress(OSError):
            return (self._directory / log).read_text(errors="replace").splitlines()[-TAIL:]
        return []

    # After it.

    def close(self) -> None:
        """Ends the worker, which ends the tasks, then the core, and removes the directory. Each
        step is taken whatever became of the one before."""
        said = bool(self._signals.count or self._signals.why)
        try:
            if self._worker is not None:
                if said:
                    self.say("stopping the worker, which ends what still runs")
                self._stop(self._worker, "worker", WORKER_WAIT)
                if self._worker.returncode != 0:
                    self._orphans_end()
                self._show("runner", self._runner.drain())
                for name, tail in self._tails:  # also of attempts the core gave up by itself
                    self._show(name, tail.drain())
        finally:
            try:
                if self._core is not None:
                    if said:
                        self.say("ending the core")
                    self._stop(self._core, "core", CORE_WAIT)
                    if self._reader is not None:
                        self._reader.join(KILL_WAIT)
                    self._turn(0)
            finally:
                shutil.rmtree(self._directory, ignore_errors=True)
                if self._directory.exists():
                    self.say(f"could not remove all of {self._directory}: remove it yourself")

    def _orphans_end(self) -> None:
        """What a worker that did not end in order leaves. The next worker on a cluster would end
        what the records of this one name; here there is none. The runner's processes end by
        themselves, but not what a task started. Each holds a lock on the file it prints to."""
        assert self._worker is not None
        files = [self._runner.path, *(tail.path for _, tail in self._tails)]
        deadline = time.monotonic() + KILL_WAIT
        while (groups := _recorded(self._directory / "a", self._worker.pid)) or not all(
            map(_let_go, files)
        ):
            for group in groups:
                with contextlib.suppress(OSError):  # it has ended meanwhile
                    os.killpg(group, signal.SIGKILL)
            if time.monotonic() > deadline:
                self.say(
                    "not all that the tasks started has ended: a process left its task's group"
                )
                return
            time.sleep(TURN)

    def _stop(self, child: "subprocess.Popen[bytes]", what: str, wait: float) -> None:
        if child.stdin is not None:
            with contextlib.suppress(OSError):
                child.stdin.close()
        if _end(child, wait, KILL_WAIT):
            self.say(f"the {what} did not stop in {wait:g} s and was sent a signal")


# The facts after which an attempt prints nothing more.
_ENDS = {"task_succeeded", "task_failed", "task_cancelled"}


def _start(
    argv: list[str],
    settings: Mapping[str, str],
    *,
    stdin: int,
    stdout: int | IO[bytes],
    stderr: IO[bytes],
) -> "subprocess.Popen[bytes]":
    try:
        return subprocess.Popen(
            argv,
            env=_environment(settings),
            start_new_session=True,
            stdin=stdin,
            stdout=stdout,
            stderr=stderr,
        )
    except OSError as error:
        raise LocalError(f"cannot start {argv[0]}: {error}") from error


def _processes() -> dict[int, tuple[int, str]]:
    """The group of every live process, and when it started in the words of the worker's records
    (`crates/agent/src/procs.rs`). A zombie has ended."""
    rows: dict[int, tuple[int, str]] = {}
    if sys.platform == "linux":
        boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        for stat in Path("/proc").glob("[0-9]*/stat"):
            # It has ended meanwhile, or, rarely, a read gives half a line: the next look has it.
            with contextlib.suppress(OSError, IndexError, ValueError):
                # After the program's name, which is in parentheses and may hold any of them.
                fields = stat.read_text(errors="replace").rpartition(")")[2].split()
                # The state is the first thread's: with others left the process lives.
                if fields[0] not in "ZX" or int(fields[17]) > 1:
                    rows[int(stat.parent.name)] = int(fields[2]), f"{boot}/{fields[19]}"
        return rows
    listed = subprocess.run(
        ["ps", "-A", "-o", "pid=,pgid=,stat=,lstart="],
        env={**os.environ, "LC_ALL": "C"},
        stdout=subprocess.PIPE,
        check=True,
    )
    for line in listed.stdout.decode(errors="replace").splitlines():
        pid, group, state, *started = line.split()
        if not state.startswith("Z"):
            rows[int(pid)] = int(group), " ".join(started)
    return rows


def _recorded(directory: Path, worker: int) -> list[int]:
    """The process groups that still run of those that the worker's records in `directory` name: the
    runner host's and one for each attempt whose code was started.

    By the worker's own rule: a group outlives the process that led it, and its id goes to no other
    meanwhile, so it is still the one recorded unless a process with that pid started at another
    time. And it must be in the session of `worker`, which this process started for it alone: no
    other process can be ended, whatever a record says."""
    rows = _processes()
    groups = []
    for path in [directory / "host", *directory.glob("running/*")]:
        try:
            record = json.loads(path.read_bytes())
            process = record.get("process", record)
            group, started, leads = process["pid"], process["started"], process["leads_group"]
        # There is none, the worker died writing it, or it is no record: a task can write there too.
        except (OSError, ValueError, LookupError, TypeError, AttributeError):
            continue
        if not leads or rows.get(group, (group, started)) != (group, started):
            continue
        members = [pid for pid, (of, _) in rows.items() if of == group]
        if any(_session(pid) == worker for pid in members):
            groups.append(group)
    return groups


def _session(pid: int) -> int | None:
    try:
        return os.getsid(pid)
    except OSError:
        return None


def _let_go(path: Path) -> bool:
    try:
        with path.open("rb") as file:
            fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except FileNotFoundError:
        return True
    except OSError:
        return False
    return True


def _end(child: subprocess.Popen[bytes], wait: float, after: float) -> bool:
    """Waits until `child` has ended, for `wait` seconds by itself, then with SIGTERM and at last
    with SIGKILL to its process group. Whether it took a signal."""
    signals = (signal.SIGTERM, signal.SIGKILL)
    for number, patience in zip((None, *signals), (wait, after, None), strict=True):
        if number is not None:
            with contextlib.suppress(OSError):
                os.killpg(child.pid, number)
        with contextlib.suppress(subprocess.TimeoutExpired):
            child.wait(patience)
            return number is not None
    return True


# The command.


def options(command: argparse.ArgumentParser) -> None:
    command.add_argument(
        "flow",
        metavar="MODULE[:FLOW]",
        help="the flow; without FLOW, the one that has the module's own name",
    )
    command.add_argument(
        "--param",
        action="append",
        default=[],
        metavar="NAME=VALUE",
        help="a parameter, any number of times. Text, dates, times and decimals are written as "
        "they are, other values as JSON. Other users of this machine can see it in the process "
        "list",
    )
    command.add_argument(
        "--params",
        type=Path,
        metavar="FILE",
        help="a JSON object with parameters; --param wins over it. Of these only the names are "
        "printed, but with --json the values too",
    )
    command.add_argument(
        "--partition",
        metavar="TIME",
        help="run it for a time its schedule is due, such as 2026-12-17T06:00:00Z, or for a date "
        "on which it is due once",
    )
    command.add_argument(
        "--json",
        action="store_true",
        help="print the core's own lines, one JSON object for each fact, the values of all "
        "parameters included; the rest goes to standard error",
    )


def main(args: argparse.Namespace) -> int:
    for stream in (sys.stdout, sys.stderr):
        # What a task prints may have no form in the terminal's encoding.
        getattr(stream, "reconfigure", lambda **_: None)(errors="backslashreplace")
    if args.json:
        getattr(sys.stdout, "reconfigure", lambda **_: None)(encoding="utf-8")
    module, flow = _named(args.flow)
    try:
        texts = _texts(args.param)
        params = {} if args.params is None else _file(args.params)
        ended = execute(
            module,
            flow,
            params,
            args.partition,
            _to_stderr if args.json else _to_stdout,
            texts=texts,
            raw=_to_stdout if args.json else None,
        )
        return {"succeeded": SUCCEEDED, "failed": FAILED}.get(ended.end, CANCELLED)
    except BrokenPipeError:  # whoever read the output has gone, and wants to hear no more
        return REFUSED
    except (LocalError, OSError) as error:
        with contextlib.suppress(OSError):
            for line in f"ostro run: {error}".split("\n"):
                _to_stderr(line.translate(_CONTROLS))
        return REFUSED
    except Exception:  # noqa: BLE001 - Python would exit with 1, which says that the run failed
        with contextlib.suppress(OSError):
            traceback.print_exc()
        return REFUSED
    finally:
        # Python flushes both at exit, and what could not be written would fail once more.
        for stream in (sys.stdout, sys.stderr):
            try:
                print(end="", file=stream, flush=True)
            except OSError:
                os.dup2(os.open(os.devnull, os.O_WRONLY), stream.fileno())


def _named(text: str) -> tuple[str, str]:
    """The module and the flow of `MODULE[:FLOW]`."""
    module, colon, flow = text.partition(":")
    return module, flow if colon else module.rpartition(".")[2]


def _to_stdout(line: str) -> None:
    print(line, flush=True)


def _to_stderr(line: str) -> None:
    print(line, file=sys.stderr, flush=True)


def _texts(given: list[str]) -> dict[str, str]:
    texts = {}
    for text in given:
        name, equals, value = text.partition("=")
        if not (name and equals):
            raise LocalError(f"--param {text}: write it as NAME=VALUE")
        texts[name] = value
    return texts


def _file(path: Path) -> dict[str, object]:
    try:
        params = json.loads(path.read_bytes())
    except (OSError, ValueError) as error:
        raise LocalError(f"--params {path}: {error}") from error
    if not isinstance(params, dict):
        raise LocalError(f"--params {path}: it must hold a JSON object")
    return params
