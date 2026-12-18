"""Breaks the system on purpose, one rule at a time, and checks that the simulator notices.

    python3 scripts/sim_mutants.py [SEEDS]

Works on a copy of the repository. Each mutant must fail within SEEDS simulations, or the matching check is worthless.
"""

import pathlib
import re
import shutil
import subprocess
import sys
import tempfile

CORE, DB, WORLD = "crates/core/src/machine.rs", "crates/sim/src/db.rs", "crates/sim/src/world.rs"
MUTANTS = [
    ("effects of a refused commit are sent", WORLD, "if dead || !valid {", "if dead {"),
    ("the journal ignores the epoch", DB, "if epoch != self.epoch {", "if false {"),
    (
        "a stale attempt may finish a task",
        CORE,
        "row.is_none_or(|row| row.attempt != Some(attempt))",
        "row.is_none()",
    ),
    (
        "the next scheduled date is not saved",
        CORE,
        ".is_none_or(|end| next <= end));\n        self.out.changes.push(Change::Dag(entry.row.clone()));",
        ".is_none_or(|end| next <= end));",
    ),
    (
        "a lost worker is not recorded",
        CORE,
        "            row.losses += 1;\n",
        "            row.losses += 1;\n            return;\n",
    ),
    (
        "a cut connection frees the slots at once",
        CORE,
        "self.with_worker(&worker, |w| w.connected = false)",
        "self.worker_gone(&worker, now)",
    ),
    (
        "the lease is shorter than the agent's deadline",
        CORE,
        "lease_ms: 12 * 60_000",
        "lease_ms: 60_000",
    ),
    (
        "the agent accepts a start that was long on its way",
        WORLD,
        "self.now >= sent + STOP_AFTER",
        "self.now > sent + 1000 * STOP_AFTER",
    ),
    (
        "a core without the lease confirms heartbeats",
        WORLD,
        "now < active.renewed_at + LEASE",
        "true",
    ),
    (
        "a pool takes one task too many",
        CORE,
        "task.pool_slots <= free",
        "free > 0 || task.pool_slots <= 1",
    ),
    (
        "max_active_tasks is off by one",
        CORE,
        "(run.dag.graph.max_active_tasks as usize)",
        "(run.dag.graph.max_active_tasks as usize + 1)",
    ),
    (
        "a restored worker is never asked to reconnect",
        CORE,
        "        self.out.effects.push(Effect::Reconnect { worker });\n",
        "",
    ),
]

root = pathlib.Path(__file__).parent.parent
seeds = sys.argv[1] if len(sys.argv) > 1 else "100000"
survived = 0
with tempfile.TemporaryDirectory() as directory:
    copy = pathlib.Path(directory) / "copy"
    files = subprocess.run(
        ["git", "ls-files", "-co", "--exclude-standard"],
        cwd=root,
        check=True,
        capture_output=True,
        text=True,
    )
    for name in files.stdout.splitlines():
        if name.startswith(("crates/", "Cargo", "rust")):
            (copy / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(root / name, copy / name)
    for what, name, old, new in MUTANTS:
        source = (copy / name).read_text()
        if source.count(old) != 1:
            sys.exit(f"mutant does not apply any more: {what}")
        (copy / name).write_text(source.replace(old, new))
        run = subprocess.run(
            ["cargo", "run", "-q", "--release", "-p", "ostro-sim", "--", seeds],
            cwd=copy,
            capture_output=True,
            text=True,
            errors="replace",
        )
        (copy / name).write_text(source)
        if "error: could not compile" in run.stderr:
            sys.exit(f"mutant does not compile: {what}\n{run.stderr[-2000:]}")
        reasons = re.findall(r"panicked at [^\n]+\n(?:assertion[^:\n]+: )?([^:\n]+)", run.stderr)
        survived += run.returncode == 0
        verdict = (
            "SURVIVED" if run.returncode == 0 else "caught by " + ", ".join(sorted(set(reasons)))
        )
        print(f"{what}: {verdict}", flush=True)
sys.exit(f"{survived} mutants survived" if survived else 0)
