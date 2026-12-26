"""Ostro's side: triggers through its command line. Runs in a container on the stack's network."""

import json
import subprocess
import sys
import time
from pathlib import Path

import common

FLOWS = Path("/flows")
IR = Path("/tmp/ir")
ENDS = {"succeeded", "failed", "cancelled"}

FRESH = """import time

import ostro
from ostro import flow, task
from stamp import write


@task
def only(n: int) -> int:
    now = time.time()
    head, _, task_id = ostro.context().idempotency_key.rsplit("/", 2)
    write(*head.split("/", 1), task_id, "begin", now)
    write(*head.split("/", 1), task_id, "end", time.time())
    return n + 1


@flow(namespace="bench")
def {name}() -> None:
    only(0)
"""


def cli(*arguments: str) -> str:
    done = subprocess.run(
        ["ostro-server", *arguments], capture_output=True, text=True, timeout=60, check=False
    )
    if done.returncode:
        raise RuntimeError(f"ostro-server {arguments[0]}: {done.stderr.strip()}")
    return done.stdout.strip()


class Ostro:
    success = "succeeded"

    def trigger(self, flow: str, run: str) -> str:
        return cli("trigger", flow, run).split("\t")[0]

    def ended(self, handle: str, flow: str) -> str | None:  # noqa: ARG002 - a run's id is enough
        state = cli("get-run", handle).split("\t")[0]
        return state if state in ENDS else None

    def schedule(self, on: bool) -> None:
        if on:
            cli("put-flow", str(IR / "tick.json"))
        else:
            cli("deactivate", "tick")


def compile_module(module: str, out: Path) -> None:
    options = ["--image", "local", "--pool", "default", "--out", str(out)]
    command = [sys.executable, "-m", "ostro", "compile", module, *options]
    subprocess.run(command, timeout=60, check=True)


def leading() -> str | None:
    try:
        leader = cli("leader")
    except RuntimeError:
        return None
    return None if leader == "nobody leads" else leader


def setup() -> None:
    leader = common.wait_for("a leader", leading, 90, 1)
    compile_module("bench_flows", IR)
    for name in ("chain", "burst", "probe"):
        cli("put-flow", str(IR / f"{name}.json"))
    for feature in ("failure-cause", "attempt-times"):
        cli("enable-feature", feature)
    print(f"leader (epoch, address): {leader}")
    for name in ("chain", "burst", "probe", "tick"):
        flow = json.loads((IR / f"{name}.json").read_text())
        print(
            f"flow {name}: tasks={len(flow['tasks'])} max_active_runs={flow['max_active_runs']} "
            f"max_active_tasks={flow['max_active_tasks']} schedule={flow['schedule']}"
        )


def latency() -> None:
    """What a command line call costs by itself: a process, a connection and a cheap question."""
    calls = []
    for _ in range(common.CHAIN_RUNS):
        sent = time.time()
        cli("leader")
        calls.append(time.time() - sent)
    print("`ostro-server leader` calls: " + " ".join(f"{call:.4f}" for call in calls))
    common.summary("one CLI call that only asks who leads", calls)


def publish(name: str) -> None:
    """The first half of E; the host's script restarts the agents, then calls `appear`."""
    sent = time.time()
    (FLOWS / f"{name}.tmp").write_text(FRESH.format(name=name))
    (FLOWS / f"{name}.tmp").rename(FLOWS / f"{name}.py")
    compile_module(name, IR)
    compiled = time.time()
    cli("put-flow", str(IR / f"{name}.json"))
    published = time.time()
    times = {"sent": sent, "compiled": compiled, "published": published}
    (common.SHARED / f"{name}.json").write_text(json.dumps(times))


def appear(name: str) -> None:
    times = json.loads((common.SHARED / f"{name}.json").read_text())
    ostro = Ostro()
    triggering = time.time()
    handle = ostro.trigger(name, name)
    accepted = time.time()
    rows = common.wait_for(name, common.Stamps().when_ended(name, [name], 1), 120)
    state = common.wait_for(f"end of {name}", lambda: ostro.ended(handle, name), 120, 0.2)
    begin = next(r["t"] for r in rows if r["event"] == "begin")
    result = {
        "to_accepted": accepted - times["sent"],
        "to_first_begin": begin - times["sent"],
        "compile": times["compiled"] - times["sent"],
        "put_flow": times["published"] - times["compiled"],
        "restart_and_handover": triggering - times["published"],
        "trigger_call": accepted - triggering,
    }
    (common.SHARED / f"{name}.json").write_text(json.dumps(result))
    print(f"E {name} state={state} " + " ".join(f"{k}={v:.4f}" for k, v in result.items()))


def e_summary(prefix: str) -> None:
    results = [json.loads(p.read_text()) for p in sorted(common.SHARED.glob(f"{prefix}*.json"))]
    for key in ("to_accepted", "to_first_begin", "restart_and_handover"):
        common.summary(f"E {key}", [r[key] for r in results])


def main(argv: list[str]) -> None:
    match argv:
        case ["setup"]:
            setup()
        case ["latency"]:
            latency()
        case ["e-publish", name]:
            publish(name)
        case ["e-trigger", name]:
            appear(name)
        case ["e-summary", prefix]:
            e_summary(prefix)
        case _:
            if not common.run(Ostro, argv):
                raise SystemExit(f"unknown command: {argv}")


if __name__ == "__main__":
    main(sys.argv[1:])
