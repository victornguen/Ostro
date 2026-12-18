"""Breaks the system on purpose, one rule at a time, and checks that the simulator notices.

    python3 scripts/sim_mutants.py [SEEDS]

Works on a copy of the repository. Each mutant must fail within SEEDS simulations, or the matching
check is worthless.
"""

import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).parent.parent
# Number of simulations each mutant gets to be caught in.
DEFAULT_SEEDS = "100000"
# Only the Rust workspace is needed to build and run the simulator.
COPIED_PREFIXES = ("crates/", "Cargo", "rust")
# Seconds one mutant may take: building the copy and running DEFAULT_SEEDS simulations. A release
# build takes a few minutes and 100,000 simulations about half a minute on a 14-core laptop, so
# this is several times that, for a slower machine. A mutant that takes longer loops, and that is
# an error of the run, not a mutant that was caught.
MUTANT_TIMEOUT = 30 * 60
SURVIVED = "SURVIVED"
# How much of cargo's stderr is shown when a mutant does not compile.
SHOWN_STDERR = 2000
# The reason a simulation panicked with: the line after "panicked at", up to its first colon.
PANIC_REASON = re.compile(r"panicked at [^\n]+\n(?:assertion[^:\n]+: )?([^:\n]+)")
CORE = "crates/core/src/machine/mod.rs"
ATTEMPTS = "crates/core/src/machine/attempts.rs"
DAGS = "crates/core/src/machine/dags.rs"
QUEUES = "crates/core/src/machine/queues.rs"
WORKERS = "crates/core/src/machine/workers.rs"
DB = "crates/sim/src/db.rs"
WORLD = "crates/sim/src/world.rs"


class MutantError(Exception):
    """A mutant that cannot be tried: it is stale or it does not compile."""


@dataclass(frozen=True)
class Mutant:
    what: str
    file: str
    old: str
    new: str

    def apply(self, source: str) -> str:
        # An exact-once match, so that a mutant whose code has moved is an error, not a silent pass.
        if source.count(self.old) != 1:
            raise MutantError(f"mutant does not apply any more: {self.what}")
        return source.replace(self.old, self.new)


MUTANTS = [
    Mutant(
        "effects of a refused commit are sent",
        WORLD,
        "            self.stats.refused_commits += 1;\n"
        "            self.nodes[node].active = None;"
        " // a fenced core forgets everything and starts over as a standby\n"
        "            return;\n",
        "            self.stats.refused_commits += 1;\n",
    ),
    Mutant("the journal ignores the epoch", DB, "if epoch != self.epoch {", "if false {"),
    Mutant(
        "a stale attempt may finish a task",
        ATTEMPTS,
        "row.is_none_or(|row| row.attempt != Some(attempt))",
        "row.is_none()",
    ),
    Mutant(
        "the next scheduled date is not saved",
        DAGS,
        ".is_none_or(|end| next <= end));\n"
        "        self.out.changes.push(Change::Dag(entry.row.clone()));",
        ".is_none_or(|end| next <= end));",
    ),
    Mutant(
        "a lost worker is not recorded",
        ATTEMPTS,
        "            row.losses += 1;\n",
        "            row.losses += 1;\n            return;\n",
    ),
    Mutant(
        "a cut connection frees the slots at once",
        CORE,
        "self.with_worker(&worker, |w| w.connected = false)",
        "self.worker_gone(&worker, now)",
    ),
    Mutant(
        "the lease is shorter than the agent's deadline",
        CORE,
        "lease_ms: 12 * 60_000",
        "lease_ms: 60_000",
    ),
    Mutant(
        "the agent accepts a start that was long on its way",
        WORLD,
        "self.now >= sent + STOP_AFTER",
        "self.now > sent + 1000 * STOP_AFTER",
    ),
    Mutant(
        "a core without the lease confirms heartbeats",
        WORLD,
        "now < active.renewed_at + LEASE",
        "true",
    ),
    Mutant(
        "a pool takes one task too many",
        QUEUES,
        "task.pool_slots <= free",
        "free > 0 || task.pool_slots <= 1",
    ),
    Mutant(
        "max_active_tasks is off by one",
        QUEUES,
        "(run.dag.graph.max_active_tasks as usize)",
        "(run.dag.graph.max_active_tasks as usize + 1)",
    ),
    Mutant(
        "a restored worker is never asked to reconnect",
        WORKERS,
        "        self.out.effects.push(Effect::Reconnect { worker });\n",
        "",
    ),
]


def copy_sources(copy: Path) -> None:
    files = subprocess.run(
        ["git", "ls-files", "-co", "--exclude-standard"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    for name in files.stdout.splitlines():
        # -c also lists a tracked file that was deleted from the working tree.
        if name.startswith(COPIED_PREFIXES) and (ROOT / name).is_file():
            (copy / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(ROOT / name, copy / name)


def panic_reasons(stderr: str) -> list[str]:
    return sorted(set(PANIC_REASON.findall(stderr)))


def outcome(mutant: Mutant, run: subprocess.CompletedProcess[str]) -> str:
    """Caught means the simulator reported a violation: it panicked with a reason. Any other
    failure is a problem of the run, which would make a mutant look caught for no good reason."""
    if "error: could not compile" in run.stderr:
        raise MutantError(f"mutant does not compile: {mutant.what}\n{run.stderr[-SHOWN_STDERR:]}")
    if run.returncode == 0:
        return SURVIVED
    reasons = panic_reasons(run.stderr)
    if not reasons:
        raise MutantError(
            f"{mutant.what}: the simulator failed without reporting a violation "
            f"(exit code {run.returncode})\n{run.stderr[-SHOWN_STDERR:]}"
        )
    return "caught by " + ", ".join(reasons)


def run_command(
    command: list[str], directory: Path, timeout: float
) -> subprocess.CompletedProcess[str]:
    """Like subprocess.run with a timeout, but a command that is too slow is killed together
    with everything it started: cargo does not stop the simulator it is running."""
    with subprocess.Popen(
        command,
        cwd=directory,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        errors="replace",
        start_new_session=True,  # its own process group, to kill the whole group
    ) as process:
        try:
            stdout, stderr = process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.communicate()
            raise
        return subprocess.CompletedProcess(command, process.returncode, stdout, stderr)


def try_mutant(mutant: Mutant, copy: Path, seeds: str) -> subprocess.CompletedProcess[str]:
    path = copy / mutant.file
    source = path.read_text()
    path.write_text(mutant.apply(source))
    try:
        return run_command(
            ["cargo", "run", "-q", "--release", "-p", "ostro-sim", "--", seeds],
            copy,
            MUTANT_TIMEOUT,
        )
    except subprocess.TimeoutExpired as error:
        raise MutantError(f"{mutant.what}: no answer after {MUTANT_TIMEOUT} seconds") from error
    finally:
        path.write_text(source)


def run_all(seeds: str) -> int:
    """The number of mutants the simulator did not catch."""
    survived = 0
    with tempfile.TemporaryDirectory() as directory:
        copy = Path(directory) / "copy"
        copy_sources(copy)
        for mutant in MUTANTS:
            verdict = outcome(mutant, try_mutant(mutant, copy, seeds))
            survived += verdict == SURVIVED
            print(f"{mutant.what}: {verdict}", flush=True)
    return survived


def main() -> int:
    seeds = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_SEEDS
    try:
        survived = run_all(seeds)
    except MutantError as error:
        print(error, file=sys.stderr)
        return 1
    if survived:
        print(f"{survived} mutants survived", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
