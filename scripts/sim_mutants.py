"""Breaks the system on purpose, one rule at a time, and checks that the simulator notices.

    python3 scripts/sim_mutants.py [SEEDS]

Works on a copy of the repository. Each mutant must fail within SEEDS simulations, or the matching
check is worthless.
"""

import re
import shutil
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
# How much of cargo's stderr is shown when a mutant does not compile.
SHOWN_STDERR = 2000
# The reason a simulation panicked with: the line after "panicked at", up to its first colon.
PANIC_REASON = re.compile(r"panicked at [^\n]+\n(?:assertion[^:\n]+: )?([^:\n]+)")
CORE = "crates/core/src/machine.rs"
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
    Mutant("effects of a refused commit are sent", WORLD, "if dead || !valid {", "if dead {"),
    Mutant("the journal ignores the epoch", DB, "if epoch != self.epoch {", "if false {"),
    Mutant(
        "a stale attempt may finish a task",
        CORE,
        "row.is_none_or(|row| row.attempt != Some(attempt))",
        "row.is_none()",
    ),
    Mutant(
        "the next scheduled date is not saved",
        CORE,
        ".is_none_or(|end| next <= end));\n"
        "        self.out.changes.push(Change::Dag(entry.row.clone()));",
        ".is_none_or(|end| next <= end));",
    ),
    Mutant(
        "a lost worker is not recorded",
        CORE,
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
        CORE,
        "task.pool_slots <= free",
        "free > 0 || task.pool_slots <= 1",
    ),
    Mutant(
        "max_active_tasks is off by one",
        CORE,
        "(run.dag.graph.max_active_tasks as usize)",
        "(run.dag.graph.max_active_tasks as usize + 1)",
    ),
    Mutant(
        "a restored worker is never asked to reconnect",
        CORE,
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
        if name.startswith(COPIED_PREFIXES):
            (copy / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(ROOT / name, copy / name)


def panic_reasons(stderr: str) -> list[str]:
    return sorted(set(PANIC_REASON.findall(stderr)))


def outcome(returncode: int, stderr: str) -> str:
    """Known gap: any failure counts as caught, whether or not the simulator panicked."""
    if returncode == 0:
        return "SURVIVED"
    return "caught by " + ", ".join(panic_reasons(stderr))


def try_mutant(mutant: Mutant, copy: Path, seeds: str) -> subprocess.CompletedProcess[str]:
    path = copy / mutant.file
    source = path.read_text()
    path.write_text(mutant.apply(source))
    try:
        # Known gap: no timeout, so a mutant that loops for ever hangs the run.
        return subprocess.run(
            ["cargo", "run", "-q", "--release", "-p", "ostro-sim", "--", seeds],
            cwd=copy,
            capture_output=True,
            text=True,
            errors="replace",
            check=False,
        )
    finally:
        path.write_text(source)


def run_all(seeds: str) -> int:
    """The number of mutants the simulator did not catch."""
    survived = 0
    with tempfile.TemporaryDirectory() as directory:
        copy = Path(directory) / "copy"
        copy_sources(copy)
        for mutant in MUTANTS:
            run = try_mutant(mutant, copy, seeds)
            if "error: could not compile" in run.stderr:
                raise MutantError(
                    f"mutant does not compile: {mutant.what}\n{run.stderr[-SHOWN_STDERR:]}"
                )
            survived += run.returncode == 0
            print(f"{mutant.what}: {outcome(run.returncode, run.stderr)}", flush=True)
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
