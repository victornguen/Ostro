"""Breaks the system on purpose, one rule at a time, and checks that the simulator notices.

    python3 scripts/sim_mutants.py [SEEDS]

Works on a copy of the repository. Each mutant must fail within SEEDS simulations, or the matching
check is worthless. Mutants named "model self-test" break the simulator's own model of the
store or the network, not the system: they show that the model's fence matters, not that the store's
or the server's does.
The harmless mutants are the other way round: each must survive, and one that fails means the
core depends again on a rule that it no longer needs.

Not listed: a gateway that takes a connection's first message again after the connection broke.
That breaks a duty the core relies on for liveness: a stream's end is followed by the cut, and
nothing of that stream comes after it. The core then holds an agent with no stream as connected and
offers it a task every accept deadline, for ever. The simulator sees that only through liveness, in
about 5 seeds of 100,000, too rarely for a mutant; the server's hub makes the rule structural and is
tested there. Nor a core that starts work which an agent accepts without the feature that it needs:
no such work reaches one, as a message goes to the stream it was decided for. The core's tests have
that one.
Exits with 1 when a mutant survives or a harmless one fails.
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
COPIED_PREFIXES = ("crates/", "examples/example-task/", "Cargo", "rust")
# Seconds one mutant may take: building the copy and running DEFAULT_SEEDS simulations. A release
# build takes a few minutes and 100,000 simulations about 90 s on a 14-core laptop, so
# this is several times that, for a slower machine. A mutant that takes longer loops, and that is
# an error of the run, not a mutant that was caught.
MUTANT_TIMEOUT = 30 * 60
SURVIVED = "SURVIVED"
# How much of cargo's stderr is shown when a mutant does not compile.
SHOWN_STDERR = 2000
# The reason a simulation panicked with: the line after "panicked at", up to its first colon.
PANIC_REASON = re.compile(r"panicked at [^\n]+\n(?:assertion[^:\n]+: )?([^:\n]+)")
LEADER = "crates/core/src/leader.rs"
ATTEMPTS = "crates/core/src/leader/attempts.rs"
RUNS = "crates/core/src/leader/runs.rs"
STATE = "crates/core/src/state.rs"
FOLD = "crates/core/src/state/fold.rs"
WAIT = "crates/core/src/state/wait.rs"
DB = "crates/sim/src/db.rs"
NODES = "crates/sim/src/world/nodes.rs"
AGENTS = "crates/sim/src/world/agents.rs"
CORE_AGENTS = "crates/core/src/leader/agents.rs"


class MutantError(Exception):
    """A mutant that cannot be tried: it is stale or it does not compile."""


def apply_edit(what: str, source: str, old: str, new: str) -> str:
    # An exact-once match, so that a mutant whose code has moved is an error, not a silent pass.
    if source.count(old) != 1:
        raise MutantError(f"mutant does not apply any more: {what}")
    return source.replace(old, new)


@dataclass(frozen=True)
class Mutant:
    what: str
    file: str
    old: str
    new: str
    # Further edits of the same mutant, as (file, old, new).
    also: tuple[tuple[str, str, str], ...] = ()

    def apply(self, source: str) -> str:
        return apply_edit(self.what, source, self.old, self.new)

    def edits(self) -> list[tuple[str, str, str]]:
        return [(self.file, self.old, self.new), *self.also]


MUTANTS = [
    Mutant(
        "an effect goes out before its batch is committed",
        NODES,
        "        lead.in_flight.push_back((clock, effects));\n",
        "        lead.in_flight.push_back((clock, Vec::new()));\n        self.release(effects);\n",
    ),
    Mutant(
        "model self-test: the journal ignores the epoch",
        DB,
        "if epoch != self.epoch {",
        "if false {",
    ),
    Mutant(
        "model self-test: the journal ignores the previous sequence number, "
        "and the check that restates it is off",
        DB,
        "if prev != self.facts.len() {",
        "if false {",
        (
            (
                NODES,
                'assert_eq!(batch.prev, length, "invariant 3: a batch meant for position {} '
                'landed at {length}", batch.prev);',
                "",
            ),
        ),
    ),
    Mutant(
        "the agent, not the core, starts user code on its own accept",
        AGENTS,
        "                self.say(agent, Up::Accepted(token));\n"
        "                self.agent_act(agent, ASK_AGAIN, token, Timer::AskStart);\n",
        "                self.say(agent, Up::Accepted(token));\n"
        "                self.start(agent, token, now);\n",
    ),
    Mutant(
        "the core sends Start without TaskRunning in its batch",
        ATTEMPTS,
        "            self.emit(Fact::TaskRunning "
        "{ at: self.now, run: token.run, task: token.task });\n",
        "",
    ),
    Mutant(
        "an agent starts an attempt after its accept deadline",
        AGENTS,
        "if self.now >= accepted_at + ACCEPT_DEADLINE {",
        "if false {",
    ),
    Mutant(
        "an agent prepares an attempt again after it let it go",
        AGENTS,
        "if !this.seen.insert(token) {",
        "if !this.seen.insert(token) && this.attempts.contains_key(&token) {",
    ),
    Mutant(
        "an agent kills its task half a lease after the last renewal",
        AGENTS,
        "let end = term + attempt.lease;",
        "let end = term + attempt.lease / 2;",
    ),
    Mutant(
        "an agent kills its task a margin after its lease",
        AGENTS,
        "let end = term + attempt.lease;",
        "let end = term + attempt.lease + 60_000;",
    ),
    Mutant(
        "a woken agent never kills what outran its lease",
        AGENTS,
        "            self.stats.overruns += 1;\n            self.kill(agent, token, false);\n",
        "            self.stats.overruns += 1;\n",
    ),
    Mutant(
        "an agent counts a renewal from its acknowledgement's arrival",
        AGENTS,
        "*term = (*term).max(sent);",
        "*term = (*term).max(self.now);",
    ),
    Mutant(
        "the core suspects an attempt without the margin after its lease",
        LEADER,
        "pub const LEASE_MARGIN_MS: Ms = 60_000;",
        "pub const LEASE_MARGIN_MS: Ms = 0;",
    ),
    Mutant(
        "the core does not extend an attempt's lease on its renewal",
        ATTEMPTS,
        "            self.set_lease(token.run, token.task, self.now);\n",
        "",
    ),
    Mutant(
        "a result with a stale token is accepted",
        ATTEMPTS,
        "|entry: &&Task| entry.token == Some(token) && entry.agent",
        "|entry: &&Task| entry.token.is_some() && entry.agent",
    ),
    Mutant(
        "the core kills every running attempt an agent reports on reconnecting",
        CORE_AGENTS,
        "                Some(_) => {}\n",
        "                Some(_) => self.effect(Effect::Kill { agent: agent.clone(), token }),\n",
    ),
    Mutant(
        "the limit index forgets the slots of a cancelling task",
        STATE,
        "for limit in flow.task(position).map_or(&[][..], |task| &task.limits) {",
        "for limit in flow.task(position).filter(|_| task.state != TaskState::Cancelling)"
        ".map_or(&[][..], |task| &task.limits) {",
    ),
    Mutant(
        "a limit with exactly the task's weight free counts as full",
        WAIT,
        "let full = capacity.saturating_sub(held) < *weight;",
        "let full = capacity.saturating_sub(held) <= *weight;",
    ),
    Mutant(
        "a task that names a missing limit reserves its other limits",
        WAIT,
        "            return Some(Block::LimitMissing { limit: missing.name.clone() });\n",
        "            reserved.extend(limits.iter().map(|limit| limit.name.clone()));\n"
        "            return Some(Block::LimitMissing { limit: missing.name.clone() });\n",
    ),
    Mutant(
        "dispatch asks once for a pool's room, so tasks behind its last place reserve limits",
        ATTEMPTS,
        "needs.filter(|_| self.pick_agent(&pool, None).is_some()) else { break };\n",
        "needs.filter(|_| self.pick_agent(&pool, None).is_some()) else {\n"
        "                        if !room { break }\n"
        "                        self.state.block(run, task, &mut reserved);\n"
        "                        continue;\n"
        "                    };\n",
        (
            (
                ATTEMPTS,
                "            let mut lacking = BTreeSet::new();\n",
                "            let mut lacking = BTreeSet::new();\n"
                "            let room = self.pick_agent(&pool, None).is_some();\n",
            ),
        ),
    ),
    Mutant(
        "work goes to an agent without the feature it needs",
        ATTEMPTS,
        "let Some(agent) = self.pick_agent(&pool, needs) else {",
        "let Some(agent) = self.pick_agent(&pool, None) else {",
    ),
    Mutant(
        "an assignment is sent again to an agent that came back without the feature",
        ATTEMPTS,
        "if !self.can_run(&agent, token.run) {",
        "if false {",
    ),
    Mutant(
        "model self-test: a message reaches whoever has the agent's name, without the feature too",
        "crates/sim/src/world/agents.rs",
        "if this.conn.is_none() || this.session != session {",
        "if false {",
    ),
    Mutant(
        "a task that waits for a feature holds up its pool",
        ATTEMPTS,
        "                    lacking.insert(feature);\n                    continue;\n",
        "                    lacking.insert(feature);\n                    break;\n",
    ),
    Mutant(
        "a task that waits for a feature reserves limits",
        ATTEMPTS,
        "                    lacking.insert(feature);\n",
        "                    lacking.insert(feature);\n"
        "                    self.state.block(run, task, &mut reserved);\n",
    ),
    Mutant(
        "a task whose pool has room goes to the least loaded agent of any pool",
        ATTEMPTS,
        "        with_room.min().map(|(_, name, _)| name.clone())\n",
        "        with_room.min()?;\n"
        "        let any = self.agents.iter().filter(|(_, entry)| entry.connected);\n"
        "        let any = any.map(|(name, entry)| (load(name), name, entry.capacity));\n"
        "        any.filter(|(load, _, most)| *load < *most as usize).min()"
        ".map(|(_, name, _)| name.clone())\n",
    ),
    Mutant(
        "dispatch ignores the limits that tasks ahead reserved",
        WAIT,
        "let kept = reserved.contains(name);",
        "let kept = false;",
    ),
    Mutant(
        "the key of a finished run is forgotten at once",
        FOLD,
        "self.forget_keys(at.saturating_sub(RECENT_KEYS_MS));",
        "self.forget_keys(at.saturating_add(1));",
    ),
    Mutant(
        "fold ignores that an attempt started",
        FOLD,
        "                self.set_task(*run, *task, |t| {\n"
        "                    t.state = Running;\n"
        "                    t.started_at = time;\n"
        "                });\n",
        "",
    ),
    Mutant(
        "fold drops the outputs of a success",
        FOLD,
        "t.outputs = outputs.clone();",
        "t.outputs = Vec::new();",
    ),
    Mutant(
        "fold counts a failure in user code as one of the infrastructure",
        FOLD,
        "Cause::User => t.user_failures = t.user_failures.saturating_add(1),",
        "Cause::User => t.infra_failures = t.infra_failures.saturating_add(1),",
    ),
    Mutant(
        "a success whose outputs are not the declared ones is accepted",
        ATTEMPTS,
        "if let Some(reason) = undeclared(declared, outputs) {",
        "if let Some(reason) = undeclared(declared, outputs).filter(|_| false) {",
    ),
    Mutant(
        "a failure its agent reports as not the task's is charged to the task's retries",
        ATTEMPTS,
        "if self.state.enabled(Feature::FailureCause) =>",
        "if false =>",
    ),
    Mutant(
        "before its feature, a failure its agent calls not the task's is charged to the platform",
        ATTEMPTS,
        "if self.state.enabled(Feature::FailureCause) =>",
        "if true =>",
    ),
    Mutant(
        "a failure's reason is written before its feature is enabled",
        ATTEMPTS,
        "!reason.is_empty() && self.state.enabled(Feature::FailureCause)",
        "!reason.is_empty()",
    ),
    Mutant(
        "the times of attempts are kept before their feature is enabled",
        FOLD,
        "self.enabled(Feature::AttemptTimes).then_some(fact.at())",
        "Some(fact.at())",
    ),
    Mutant(
        "a new assignment keeps the start and the end of the attempt before",
        FOLD,
        "(t.assigned_at, t.started_at, t.ended_at) = (time, None, None);",
        "t.assigned_at = time;",
    ),
    Mutant(
        "an abandoned assignment keeps its time",
        FOLD,
        "                    t.assigned_at = None;\n",
        "",
    ),
    Mutant(
        "a start is recorded without its time",
        FOLD,
        "                    t.started_at = time;\n",
        "",
    ),
    Mutant(
        "a failure is recorded without the time the attempt ended",
        FOLD,
        "                    t.ended_at = time;\n                    if reason.is_some() {\n",
        "                    if reason.is_some() {\n",
    ),
    Mutant(
        "a run's cancellation is recorded without its time",
        FOLD,
        "                    row.cancel_at = time;\n",
        "",
    ),
    Mutant(
        "publishing or activating a flow ends the pause of its schedule",
        FOLD,
        "                entry.active = true;\n",
        "                entry.active = true;\n                entry.paused = false;\n",
    ),
    Mutant(
        "a resume does not arm the schedule",
        LEADER,
        " | Fact::SchedulePaused { flow, .. } => {",
        " => {",
    ),
    Mutant(
        "a resume leaves the schedule's cursor where the pause began",
        FOLD,
        "                if !paused {\n"
        "                    entry.cursor = *at;\n"
        "                }\n",
        "",
    ),
    Mutant(
        "a schedule goes on while it is paused",
        STATE,
        "self.active && !self.paused",
        "self.active",
    ),
    Mutant(
        "a schedule is paused before the feature is enabled",
        RUNS,
        "if !self.state.enabled(feature) =>",
        "if false =>",
    ),
    Mutant(
        "time may go back: no clamp in the core and no check in fold",
        LEADER,
        "self.now = now.max(self.state.time());",
        "self.now = now;",
        (
            (LEADER, "let now = now.max(state.time());", ""),
            (FOLD, "if fact.at() < self.time {", "if false {"),
        ),
    ),
]

# The simulated gateway passes an agent's messages only on its newest connection. What an older
# connection says about an attempt is checked by the core against the attempt's token and agent, so
# passing it on must be harmless.
HARMLESS_WHY = "fenced by token and agent in the core"
HARMLESS = [
    Mutant(
        "messages of an older connection of an agent are taken",
        NODES,
        "_ if session != current || !open => return,",
        "_ if !open => return,",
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
    originals: dict[Path, str] = {}
    try:
        for file, old, new in mutant.edits():
            path = copy / file
            source = path.read_text()
            originals.setdefault(path, source)
            path.write_text(apply_edit(mutant.what, source, old, new))
        return run_command(
            ["cargo", "run", "-q", "--release", "-p", "ostro-sim", "--", seeds],
            copy,
            MUTANT_TIMEOUT,
        )
    except subprocess.TimeoutExpired as error:
        raise MutantError(f"{mutant.what}: no answer after {MUTANT_TIMEOUT} seconds") from error
    finally:
        for path, source in originals.items():
            path.write_text(source)


def run_all(seeds: str) -> int:
    """The number of mutants the simulator did not catch, and of harmless ones it did."""
    wrong = 0
    with tempfile.TemporaryDirectory() as directory:
        copy = Path(directory) / "copy"
        copy_sources(copy)
        for mutant in MUTANTS:
            verdict = outcome(mutant, try_mutant(mutant, copy, seeds))
            wrong += verdict == SURVIVED
            print(f"{mutant.what}: {verdict}", flush=True)
        for mutant in HARMLESS:
            verdict = outcome(mutant, try_mutant(mutant, copy, seeds))
            wrong += verdict != SURVIVED
            print(f"{mutant.what} ({HARMLESS_WHY}): {verdict}", flush=True)
    return wrong


def main() -> int:
    seeds = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_SEEDS
    try:
        wrong = run_all(seeds)
    except MutantError as error:
        print(error, file=sys.stderr)
        return 1
    if wrong:
        print(f"{wrong} mutants survived, or harmless ones were caught", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
