"""What is measured and how: the same code times both sides. Standard library only.

Every time is `time.time()` inside the containers' one virtual machine: the driver's just before it
sends a trigger, a task's own when its body begins and ends.
"""

import json
import math
import random
import sys
import time
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable
from datetime import datetime
from itertools import accumulate, pairwise
from pathlib import Path
from typing import Protocol, TypedDict

SHARED = Path("/stamps")
CHAIN_TASKS, CHAIN_RUNS = 10, 30
BURST_TASKS, BURST_RUNS = 20, 50
PROBE_RUNS = 4
FIRINGS = 5
MINUTE = 60


class Stamp(TypedDict):
    flow: str
    run: str
    task: str
    event: str
    t: float


class System(Protocol):
    success: str

    def trigger(self, flow: str, run: str) -> str:
        """Returns once the system has accepted it, with what `ended` asks by."""
        ...

    def ended(self, handle: str, flow: str) -> str | None:
        """The run's final state, or None while it has none."""
        ...

    def schedule(self, on: bool) -> None:
        """Starts and stops the flow `tick`."""
        ...


class Stamps:
    def __init__(self) -> None:
        self.offset = 0
        self.rows: list[Stamp] = []

    def of(self, flow: str, runs: Iterable[str] | None = None) -> list[Stamp]:
        path = SHARED / "stamps.jsonl"
        if path.exists():
            with path.open("rb") as file:
                file.seek(self.offset)
                data = file.read()
            whole = data[: data.rfind(b"\n") + 1]
            self.offset += len(whole)
            self.rows += [json.loads(line) for line in whole.splitlines()]
        wanted = None if runs is None else set(runs)
        mine = (r for r in self.rows if r["flow"] == flow)
        return [r for r in mine if wanted is None or r["run"] in wanted]

    def when_ended(self, flow: str, runs: list[str], ends: int) -> Callable[[], list[Stamp] | None]:
        def get() -> list[Stamp] | None:
            rows = self.of(flow, runs)
            return rows if sum(r["event"] == "end" for r in rows) >= ends else None

        return get


def wait_for[T](what: str, get: Callable[[], T | None], seconds: float, poll: float = 0.05) -> T:
    deadline = time.monotonic() + seconds
    while (value := get()) is None:
        if time.monotonic() > deadline:
            raise TimeoutError(f"{what}: not within {seconds} s")
        time.sleep(poll)
    return value


def percentile(values: list[float], p: int) -> float:
    """Nearest rank: always one of the measured values."""
    ordered = sorted(values)
    return ordered[max(0, math.ceil(p * len(ordered) / 100) - 1)]


def summary(name: str, values: list[float], unit: str = "s") -> None:
    print(
        f"{name}: n={len(values)} min={min(values):.4f} p50={percentile(values, 50):.4f} "
        f"p95={percentile(values, 95):.4f} max={max(values):.4f} {unit}",
        flush=True,
    )


def exactly_once(rows: list[Stamp], runs: int, tasks: int) -> str:
    counts = Counter((r["run"], r["task"], r["event"]) for r in rows)
    repeated = sum(n != 1 for n in counts.values())
    expected = runs * tasks * 2
    verdict = "ok" if not repeated and len(counts) == expected else "WRONG"
    return f"{verdict} ({len(counts)} of {expected} stamps, {repeated} written more than once)"


def position(task: str) -> int:
    """Where a task is in the chain: `step` is first, `step_2` and `step__2` come after it."""
    number = task.rpartition("_")[2]
    return int(number) if number.isdigit() else 0


# A. The gap between dependent tasks.


def _one_chain(system: System, stamps: Stamps, run: str) -> tuple[dict[str, float], list[float]]:
    sent = time.time()
    handle = system.trigger("chain", run)
    called = time.time() - sent
    rows = wait_for(run, stamps.when_ended("chain", [run], CHAIN_TASKS), 900)
    state = wait_for(f"end of {run}", lambda: system.ended(handle, "chain"), 120, 0.2)
    begins = {position(r["task"]): r["t"] for r in rows if r["event"] == "begin"}
    ends = {position(r["task"]): r["t"] for r in rows if r["event"] == "end"}
    gaps = [begins[later] - ends[earlier] for earlier, later in pairwise(sorted(begins))]
    times = {
        "trigger_call": called,
        "to_first_begin": min(begins.values()) - sent,
        "to_last_end": max(ends.values()) - sent,
    }
    print(
        f"run {run} state={state} "
        + " ".join(f"{name}={value:.4f}" for name, value in times.items())
        + " gaps_ms="
        + ",".join(f"{gap * 1000:.1f}" for gap in gaps),
        flush=True,
    )
    times["ok"] = float(state == system.success)
    return times, gaps


def chain(system: System, tag: str) -> None:
    stamps = Stamps()
    runs = [f"a-{tag}-{i:02d}" for i in range(1, CHAIN_RUNS + 1)]
    measured: dict[str, list[float]] = defaultdict(list)
    gaps: list[float] = []
    for run in runs:
        # So that a trigger meets a system's own periodic loop at no fixed point of it.
        time.sleep(1 + random.random())
        times, run_gaps = _one_chain(system, stamps, run)
        gaps += run_gaps
        for name, value in times.items():
            measured[name].append(value)
    print(f"runs succeeded: {int(sum(measured.pop('ok')))} of {len(runs)}")
    print(f"each task once: {exactly_once(stamps.of('chain', runs), len(runs), CHAIN_TASKS)}")
    print(f"negative gaps (tasks out of order): {sum(gap < 0 for gap in gaps)}")
    summary("A gap between dependent tasks", gaps)
    for name, values in measured.items():
        summary(f"A {name}", values)


# B. A burst, and the probe of how many tasks can run at once.


def peak(rows: list[Stamp]) -> int:
    """The most tasks between their begin and end stamps at once; at a tie, ends count first."""
    steps = sorted((r["t"], 1 if r["event"] == "begin" else -1) for r in rows)
    return max(accumulate(step for _, step in steps))


def burst(system: System, flow: str, prefix: str, count: int) -> None:
    runs = [f"{prefix}-{i:02d}" for i in range(1, count + 1)]
    handles: dict[str, str] = {}
    calls: list[float] = []
    first = time.time()
    for run in runs:
        sent = time.time()
        handles[run] = system.trigger(flow, run)
        calls.append(time.time() - sent)
    triggered = time.time()
    stamps = Stamps()
    rows = wait_for(prefix, stamps.when_ended(flow, runs, count * BURST_TASKS), 1800, 0.2)
    begins = [r["t"] for r in rows if r["event"] == "begin"]
    last = max(r["t"] for r in rows if r["event"] == "end")
    result = {
        "runs": runs,
        "handles": handles,
        "first_trigger_to_last_end": last - first,
        "tasks_per_second": count * BURST_TASKS / (last - first),
        "first_trigger_to_last_accepted": triggered - first,
        "first_trigger_to_first_begin": min(begins) - first,
        "peak_in_stamps": peak(rows),
    }
    (SHARED / f"{prefix}.json").write_text(json.dumps(result))
    print(
        f"burst {prefix}: {count} runs, {count * BURST_TASKS} tasks, "
        + " ".join(
            f"{name}={value:.3f}"
            for name, value in result.items()
            if name not in {"runs", "handles"}
        ),
        flush=True,
    )
    summary(f"trigger call in {prefix}", calls)


def verify(system: System, flow: str, prefix: str) -> None:
    result = json.loads((SHARED / f"{prefix}.json").read_text())
    states = Counter(
        wait_for(run, lambda h=handle: system.ended(h, flow), 600, 0.2)
        for run, handle in result["handles"].items()
    )
    rows = Stamps().of(flow, result["runs"])
    print(f"{prefix} run states: {dict(states)}")
    print(f"{prefix} each task once: {exactly_once(rows, len(result['runs']), BURST_TASKS)}")


def burst_summary(tag: str) -> None:
    results = [json.loads(p.read_text()) for p in sorted(SHARED.glob(f"b-{tag}-*.json"))]
    summary("B first trigger to last end", [r["first_trigger_to_last_end"] for r in results])
    summary("B tasks per second", [r["tasks_per_second"] for r in results], "tasks/s")
    summary("B most tasks at once in stamps", [r["peak_in_stamps"] for r in results], "tasks")


# D. Scheduled start.


def due(run: str) -> float:
    """The moment a scheduled run was for, which both systems write into its name."""
    return datetime.fromisoformat(run.removeprefix("scheduled__")).timestamp()


def scheduled(system: System) -> None:
    stamps = Stamps()
    enabled = time.time()
    system.schedule(on=True)
    print(f"schedule enabled at {enabled:.3f}; counted: the first {FIRINGS} runs due after that")

    def all_fired() -> bool | None:
        ended = [r for r in stamps.of("tick") if r["event"] == "end" and due(r["run"]) > enabled]
        return True if len(ended) >= FIRINGS else None

    wait_for("scheduled firings", all_fired, (FIRINGS + 4) * MINUTE, 1)
    system.schedule(on=False)
    delays: list[float] = []
    moments: list[float] = []
    for row in sorted(stamps.of("tick"), key=lambda r: r["t"]):
        if row["event"] != "begin":
            continue
        boundary = math.floor(row["t"] / MINUTE) * MINUTE
        counted = due(row["run"]) > enabled and len(delays) < FIRINGS
        if counted:
            delays.append(row["t"] - boundary)
            moments.append(due(row["run"]))
        mark = "counted" if counted else "not counted: due before it was enabled, or past the fifth"
        print(
            f"firing run={row['run']} begin={row['t']:.3f} begin-minute_boundary="
            f"{row['t'] - boundary:.4f} due-minute_boundary={due(row['run']) - boundary:.0f} {mark}"
        )
    steps = [later - earlier for earlier, later in pairwise(moments)]
    print(f"seconds between counted firings (60 = none missed): {steps}")
    summary("D minute boundary to first begin", delays)


# Figures the host's script collects as text.


def mib(amount: str) -> float:
    units = {"GiB": 1024.0, "MiB": 1.0, "KiB": 1 / 1024, "B": 1 / 1048576}
    for unit, factor in units.items():
        if amount.endswith(unit):
            return float(amount.removesuffix(unit)) * factor
    raise ValueError(amount)


def noise(own: str) -> None:
    """Reads `name cpu% mem / limit` lines; says what containers outside this stack were using."""
    lines = [line.split() for line in sys.stdin if not line.startswith(own)]
    cpu = sum(float(parts[1].rstrip("%")) for parts in lines)
    memory = sum(mib(parts[2]) for parts in lines)
    print(
        f"containers outside this stack: {len(lines)}, together {cpu:.1f}% CPU, {memory:.0f} MiB",
        flush=True,
    )


def footprint(own: str) -> None:
    """Reads `sample name cpu% mem / limit` lines of this stack's containers."""
    cpu: dict[str, list[float]] = defaultdict(list)
    memory: dict[str, list[float]] = defaultdict(list)
    totals: dict[str, list[float]] = defaultdict(lambda: [0.0, 0.0])
    for line in sys.stdin:
        print("sample " + line.rstrip())
        sample, name, percent, amount = line.split()[:4]
        service = name.removeprefix(own).removesuffix("-1")
        cpu[service].append(float(percent.rstrip("%")))
        memory[service].append(mib(amount))
        if service != "driver":
            totals[sample][0] += float(percent.rstrip("%"))
            totals[sample][1] += mib(amount)
    for sample, (percent, amount) in totals.items():
        print(f"sample {sample} sum without the driver: {percent:.2f}% CPU {amount:.1f} MiB")
    for service, percents in cpu.items():
        summary(f"F idle memory {service}", memory[service], "MiB")
        summary(f"F idle CPU {service}", percents, "% of one core")
    summary("F idle memory, sum without the driver", [m for _, m in totals.values()], "MiB")
    summary("F idle CPU, sum without the driver", [c for c, _ in totals.values()], "% of one core")


def cpu_time() -> None:
    """Reads `rep service usec_before usec_after`; a burst is 1000 tasks."""
    used: dict[str, list[float]] = defaultdict(list)
    totals: dict[str, float] = defaultdict(float)
    for line in sys.stdin:
        rep, service, before, after = line.split()
        seconds = (int(after) - int(before)) / 1e6
        used[service].append(seconds)
        if service != "driver":
            totals[rep] += seconds
    for service, values in used.items():
        summary(f"C CPU per 1000 tasks, {service}", values, "CPU-s")
    summary("C CPU per 1000 tasks, sum without the driver", list(totals.values()), "CPU-s")


def _figures(argv: list[str]) -> bool:
    match argv:
        case ["now"]:
            print(time.time())
        case ["noise", own]:
            noise(own)
        case ["footprint", own]:
            footprint(own)
        case ["cpu"]:
            cpu_time()
        case _:
            return False
    return True


def run(system: Callable[[], System], argv: list[str]) -> bool:
    """The commands both sides share. False: not one of them."""
    match argv:
        case ["a", tag]:
            chain(system(), tag)
        case ["b", tag, rep]:
            burst(system(), "burst", f"b-{tag}-{rep}", BURST_RUNS)
        case ["b-verify", tag, rep]:
            verify(system(), "burst", f"b-{tag}-{rep}")
        case ["b-summary", tag]:
            burst_summary(tag)
        case ["probe", tag]:
            burst(system(), "probe", f"p-{tag}", PROBE_RUNS)
            verify(system(), "probe", f"p-{tag}")
        case ["d"]:
            scheduled(system())
        case _:
            return _figures(argv)
    return True
