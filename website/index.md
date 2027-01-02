---
layout: page
sidebar: false
title: Home
description: A workflow orchestrator that records every decision as a fact in Postgres before anyone acts on it.
---

<HomeHero>

# A workflow orchestrator that writes every decision down first

You write flows in Python, Rust or Go with %product%'s own SDKs, and workers run them. One leader decides what happens next, and records each decision as a fact in Postgres before anyone acts on it.

<div class="hero-do">

[How it works](./how-it-works){.cta} [Quick start](./quick-start){.cta .is-quiet}

<p class="hero-state"><svg viewBox="0 0 18 18" aria-hidden="true"><path d="M6.5 2.5h5M7.5 2.5v5L3.6 14a1 1 0 0 0 .9 1.5h9a1 1 0 0 0 .9-1.5l-3.9-6.5v-5M5.6 11h6.8" /></svg>Early prototype, not usable yet</p>
</div>

</HomeHero>

<div class="home">

<section class="write">
<div class="write-words">
<div>

## Tasks are typed functions

In Python a decorator makes a function a task, and a flow is a function that calls tasks. What a task returns has a type, and the compiler checks the types from task to task before a flow is published. A whole flow can also be [written in Rust or Go](./guides/rust-and-go).

A task can also be a program in any language. A worker runs only the programs that its operator has listed.

</div>
<div>

### One command runs a flow on your machine

`python -m ostro run` runs one flow once. It starts the same core and the same worker as a cluster does, with the journal in memory, so it needs neither Postgres nor object storage.

<div class="terminal">

```txt
$ python -m ostro run demo:chain --param n=3 --param seconds=1
double#1 succeeded after 0.11 s: 6
flaky#1 failed after 0.12 s: RuntimeError: the first attempt fails on purpose; attempt 2 in 1.00 s
flaky#2 succeeded after 0.14 s: 7
slow#1 succeeded after 1.15 s: 7
total#1 succeeded after 0.12 s: 13
run succeeded after 3.49 s: 4 succeeded
```

</div>
<p class="small">Shortened to the lines that say how each attempt ended. The times are from one run, not a measurement.</p>

</div>
</div>
<div class="write-code">

```python
# demo.py
import time
from datetime import timedelta

import ostro
from ostro import Retry, flow, task


@task
def double(n: int) -> int:
    return n * 2


@task(retry=Retry(max_attempts=2, delay=timedelta(seconds=1)))
def flaky(n: int) -> int:
    if ostro.context().attempt == 1:
        raise RuntimeError("the first attempt fails on purpose")
    return n + 1


@task
def slow(n: int, seconds: int) -> int:
    time.sleep(seconds)
    return n


@task
def total(a: int, b: int) -> int:
    return a + b


@flow(namespace="demo")
def chain(n: int, seconds: int = 20) -> None:
    doubled = double(n)
    total(doubled, slow(flaky(doubled), seconds))
```

</div>
</section>

<section class="outlive">
<div>

## A leader can die in the middle of the work

In a test, the leading server was killed 100 times while runs went on. All 2,278 runs succeeded, and each of their 13,668 tasks succeeded exactly once.

After each kill the lease was taken again within 4.95 to 5.11 seconds. That is the lease running out: it lasts 5 seconds from its last renewal.

<p class="small">Measured on 20 December 2026 on an Apple M4 Pro with 14 cores and 24 GB. Three servers ran on it, with two agents played by the test, and Postgres 17.12 with a synchronous standby in Docker.</p>

</div>
<KillDots />
</section>

<section class="pair">
<div>

## Large values stay out of the journal

A value of up to 4,096 bytes of JSON travels in the journal itself. An output declared as `Ref[...]` goes to S3-compatible storage, and the journal gets a reference to exactly the version that this attempt wrote. A larger value that is not declared so is refused, and the attempt fails.

<RefFigure />

</div>
<div>

## The console says why a task waits

It shows runs and tasks, what each task was given and returned, what it printed, and its source. A waiting task has its reason beside it, as the servers know it.

<WhyFigure />

</div>
</section>

<section class="moves">

## How it works, in four moves

<ol>
<li>

### You publish a flow

The SDK compiles it to a description. The leader checks the description, without importing your code, and records it. [See the pieces](./how-it-works#the-pieces)

<MoveFacts :kinds="['FlowRegistered', 'FlowActivated']" />

</li>
<li>

### The leader decides and records

A trigger or a schedule starts a run. The leader commits what follows from it as facts, and only then tells anyone. [What a fact is](./how-it-works#what-a-fact-is)

<MoveFacts :kinds="['RunCreated', 'RunStarted', 'TaskReady', 'TaskAssigned']" />

</li>
<li>

### An agent runs the task and reports

It prepares a process, waits for the recorded start, runs the function and sends the result until it is settled. [Follow one run](./how-it-works#the-life-of-one-run)

<MoveFacts :kinds="['TaskRunning', 'TaskSucceeded']" />

</li>
<li>

### Everything else is the journal, read again

The standbys fold the same facts, the console shows what they fold to, and after a failure the next leader starts from there. [When the leader dies](./how-it-works#when-the-leader-dies)

<MoveFacts />

</li>
</ol>
</section>

<section class="absent">
<div>

## What is not built

%product% is an early prototype. If one of these matters to you, it is not ready for you yet.

</div>

- **Limits by flow, and pages for rights.** A server can ask callers for a token, of a file or of your sign-in, and allows what [roles](/guides/roles) give, but a role counts for all flows, and the console has no page for roles or for [who did what](/guides/audit). By default nobody is asked, and anyone who reaches a server can publish, start and cancel. Traffic to the servers is not encrypted.
- **Isolation between tasks.** They run as the agent's user, with no CPU or memory limit from the system.
- **Container images for single tasks.** A task runs in its worker's own image.
- **SDKs for Java, Kotlin and other languages.** There are SDKs for Python, Rust and Go. Other languages take part as programs.
- **Rights over secrets, and a client for Vault.** Tasks read [the secrets they declare](/guides/secrets-and-connections), but whoever may publish in a namespace can read its secrets, and Vault is reached through a program of yours.
- **Alerts.** Nothing calls you when a run fails.
- **Proof that a worker is dead.** Nothing watches for it, so a task whose worker falls silent starts again only when its lease and another minute have passed.
- **Removal from object storage.** Old days and runs leave the databases by [the ages you set](/guides/retention), but logs and values stay in the bucket.

</section>

</div>
