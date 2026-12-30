# 0023. Testing a flow

Status: accepted, 2026-12-30.

Whoever writes a flow wants tests of it: that the values fit from task to task, that a retry helps, that what comes
after a failure is skipped. The functions of the tasks can be called by themselves, but that shows nothing of the graph,
the types on its edges or the retries.

## Decision

`ostro.testing.run(flow, params=..., partition=..., timeout=...)` runs one flow for real and returns a `Run`: how it
ended, each task's state, attempts, reason, output and printed lines, and the path the run took. It is
`python/ostro/testing.py`, on top of the function behind `python -m ostro run` (0022), and uses the standard library
only.

**A real run, not a model of one.** The core, the worker and the runner are a cluster's, so a test sees the decisions
that a cluster makes. A second scheduler in Python, for tests, would have to be kept equal to the first, and a test that
passes on the copy alone is worse than none. The price is time, under a second for a flow of two short tasks (measured
below), and two programs that have to be built.

**No stand-in for storage.** In a run on one machine values by reference are files already (0013, "Values as files"),
written and read by the runner's own code with its checks of size, schema and type. A stand-in would take those checks
out of the test and save nothing, for there is no service to replace.

**Plain functions, not a plugin.** One call that returns plain data needs no fixture, no configuration and no assertion
helpers, and does not tie the SDK to a test runner. The kit imports none. Its own tests use `unittest`; no other runner
was tried.

**A missing program is an error.** Without `ostro-server` and `ostro-agent` the kit raises and says how to build them.
It does not skip: a skipped test is not a pass.

**A run out of time raises.** After `timeout` seconds, 60 by default, the run is cancelled, cleaned up, and a
`TimeoutError` has the last lines of what it said. Returned as a run that was cancelled, it would pass a test that looks
at one finished task and not at the end. There is always a limit, since a test that hangs tells nobody why. It bounds
the run and not the call: the tasks are told to end and have the worker's 10 s for it, and a worker or a core that does
not stop has the waits of 0022. A run that ends by itself while it is being cancelled is returned with its own end.

**A run that was lost raises, one that failed does not.** That a flow fails in the right way is something to test.

**Outputs have their declared types.** The facts hold JSON. The kit makes the value from the annotation with the
runner's own decoder, when `output` is asked for, so that a value that does not fit, as a command's may not, hides
nothing else of the run. The annotations are those of the flow as the test's process has it.

**Values by reference are read before the run's directory goes.** Once the run has ended, and before anything is stopped
or removed, the kit reads the accepted object of each output and keeps its bytes. A file that is gone, cannot be read or
has another size than its reference says is a `LookupError` at that task's `output` and leaves the rest as it is. Values
of failed attempts are not read.

**What is kept is bounded.** Of the text the last 4,000,000 characters, as a task can print without end. Of the values
by reference 64 MiB for the run, in the order in which the tasks succeeded; one that would go beyond that is passed
over, and its `output` says so. The bytes stay until the `Run` and its outcomes are dropped, and rows are made of them
each time `output` is asked for.

**Modules are found as the test finds them.** A test runner may have added directories to `sys.path`. The kit hands them
to the compiler and the worker, so that a test file can hold its own flows. It leaves out the library and the packages
of the interpreter: the children have those by themselves, and another Python that a task starts must not get them.

**Ctrl-C ends the test too.** The run is cancelled and cleaned up as by the command, and then the signal does what it
would have done without the kit. This holds in the main thread; a run in another takes no signals.

## What a test cannot do

- **Patch a task.** The tasks run in other processes, which import the module anew, so `mock.patch` in the test does not
  reach them. Files, parameters and environment variables do, but of the `OSTRO_*` ones only `OSTRO_COMMANDS`. A task
  called by itself, without a run, can be patched like any function.
- **Run a flow that cannot be imported:** one of the script that Python was started with, or one made in a function.
- **See what a run on one machine does not show** (0022): another machine's packages, a bucket, other runs, a lost
  worker. And its side effects are real.

## Left out

| Not built | What would bring it back |
| --- | --- |
| A plugin for a test runner, fixtures, assertion helpers | the same lines around `run` in the tests of several flows |
| Stand-ins for secrets | secrets in the SDK, which has none yet. Until then the environment does |
| A clock that runs faster | flows whose waits cannot be made short for a test. Today a short `delay` does |
| A choice of the outputs to read | tests with tables beyond 64 MiB |
| One core for many tests | suites in which the start of each run is what takes the time. It would be state that the tests share |
| A cancel from the test, outcomes of each attempt, an `async` form | a test that needs one. The facts of the run are in `Run.facts` meanwhile |

## Limits known

- Directories that a `.pth` file adds outside the interpreter's packages are handed to the children too, and so to any
  other Python that a task starts.
- The error for a module that does not compile has all that the import printed, with no bound.
- A flow body that depends on the environment is traced again when an `output` is asked for. If the test had patched the
  environment only around `run`, a task may be missing then, which is a `LookupError`.
- A run that says more than the bound of the text loses the earlier lines of `printed` too.

## Measured

The run of the README's example, two short tasks with a table of two rows between them, on an Apple M4 Pro with 14 cores
and 24 GB, macOS 27.3.1, Python 3.12.13, debug builds of both programs, a load average of about 5. Five runs of
`python -m unittest` with that test alone, one after another, as `unittest` told the time: 0.86, 0.71, 0.66, 0.75 and
0.71 s. Linux was not measured.
