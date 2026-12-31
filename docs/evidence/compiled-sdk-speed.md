# Speed of tasks written with the Rust and Go SDKs, against Python tasks

Measured 2026-12-31, for `docs/adr/0030-sdks-for-compiled-languages.md`. The two SDKs were measured apart, each
against Python tasks in its own session, so each language's figures are to be read against the Python figures beside
them and not against the other language's. The machine was busy with other builds both times; nothing here is what an
idle machine gives. Linux and a cluster were not measured.

What it shows: a task's own work is 4.7 times faster in Rust and 6.6 times faster in Go on a sum over 20,000,000
integers, and 3.8 times faster in Go on reading a table of 51 MB. A task that does nothing is no faster: the median
of a whole run was 8 to 10 ms longer in both sessions. A command is still started by the Python runner host, and the
program's own start (4 to 5 ms) is a small part of the 100 ms that an attempt takes.

## Rust

Mac16,7: Apple M4 Pro, 14 cores, 24 GB, macOS 27.3.1 (26C91), rustc 1.100.0, Python 3.12.13. The machine was shared with other
builds: load average 9 to 15 throughout. Server and agent are a debug build of this repository; the task programs are a release build (954,128 bytes for `speed`). Taken before the last changes to
dependency versions, two error messages and how the description is written, none of them on the measured path.

`cargo test --release -p pipeline --test speed -- --ignored --nocapture`: each case 20 runs after one that is not
counted, the four cases turn by turn, a fresh server and agent for each run, times from the core's facts. Run twice.

Medians in ms (first run / second):

| | run_created..run_finished | task_assigned..task_succeeded | task_running..task_succeeded |
| --- | --- | --- | --- |
| Python, does nothing | 258 / 263.5 | 131.5 / 136 | 97.5 / 101 |
| compiled, does nothing | 266.5 / 273 | 144.5 / 143.5 | 108.5 / 110 |
| Python, sum of squares mod p to 20,000,000 | 934.5 / 943.5 | 807 / 819 | 772.5 / 780 |
| compiled, same | 322.5 / 326 | 201 / 198.5 | 165.5 / 163.5 |

A compiled task that does nothing is **slower** than a Python one, by 7 to 13 ms. A likely reason, not measured: a
Python task is forked from a host already loaded, a command is a new process plus its files. The program alone,
`speed ostro task nothing`, took 3.91 ms (median of 20; 3.33 to 5.1).

The computation alone, without the worker: compiled, the whole process, 57.6 ms (54.7 to 59.9); the Python function in
a running interpreter, 720.5 ms (699.9 to 727.5). Both answered 2064000.

The three standalone timings came from throwaway scripts, run in `sdk/rust` after the release build. The program, first
for `nothing` (no input), then for `squares` (with `in/n.json` holding `20000000`):

```python
base = tempfile.mkdtemp(prefix="ostro-exec-")
os.mkdir(base + "/in")
os.mkdir(base + "/out")
open(base + "/in/n.json", "w").write("20000000")  # for squares
env = dict(os.environ, OSTRO_CONTRACT="1", OSTRO_IN=base + "/in", OSTRO_OUT=base + "/out")
spans = []
for turn in range(21):
    start = time.perf_counter()
    subprocess.run(
        [os.path.abspath("target/release/speed"), "ostro", "task", NAME], env=env, check=True
    )
    if turn:
        spans.append((time.perf_counter() - start) * 1000)
print(statistics.median(spans), min(spans), max(spans))
```

The function, with `python/.venv/bin/python`:

```python
spans = []
for turn in range(21):
    start = time.perf_counter()
    answer = squares(20_000_000)  # the body of speed_flow.py's task
    if turn:
        spans.append((time.perf_counter() - start) * 1000)
print(statistics.median(spans), min(spans), max(spans))
```

```
nothing (the script printed only these): median 3.91, min 3.33, max 5.1
squares, compiled: [57.4, 56.7, 56.6, 54.7, 58.8, 56.6, 57.4, 56.9, 57.9, 58.5, 57.7, 57.9, 55.9, 55.7, 55.7, 59.1, 59.2, 58.0, 58.1, 59.9]
squares, Python:   [725.5, 700.6, 727.5, 699.9, 722.8, 722.7, 721.2, 724.9, 717.5, 719.8, 724.5, 719.0, 723.9, 725.8, 719.2, 718.5, 718.8, 719.6, 722.7, 718.4]
load average then: 9.29 12.56 12.13
```

Raw, first run:

```
uptime before: load averages 13.71 14.70 12.69; after: 11.33 13.87 12.50
Python, does nothing
  run: [257, 270, 262, 248, 257, 262, 271, 259, 247, 264, 253, 246, 263, 251, 260, 268, 269, 252, 257, 243]
  assigned..succeeded: [130, 133, 124, 130, 133, 145, 134, 131, 129, 130, 132, 127, 135, 129, 132, 135, 132, 129, 133, 128]
  running..succeeded: [98, 95, 94, 95, 99, 106, 101, 98, 96, 96, 96, 96, 101, 96, 99, 102, 99, 97, 99, 95]
compiled, does nothing
  run: [254, 271, 264, 251, 272, 254, 280, 286, 287, 271, 265, 252, 259, 267, 322, 266, 289, 261, 269, 260]
  assigned..succeeded: [139, 156, 136, 131, 152, 137, 138, 155, 147, 144, 135, 130, 146, 150, 147, 150, 160, 145, 140, 141]
  running..succeeded: [107, 120, 101, 100, 110, 101, 105, 114, 113, 110, 102, 98, 108, 112, 113, 117, 112, 109, 105, 108]
Python, sum of squares
  run: [927, 956, 915, 907, 903, 921, 933, 949, 936, 932, 933, 934, 943, 937, 935, 951, 926, 938, 935, 935]
  assigned..succeeded: [807, 825, 792, 792, 783, 799, 797, 811, 792, 799, 814, 806, 812, 807, 801, 813, 810, 820, 817, 818]
  running..succeeded: [770, 789, 760, 756, 750, 763, 764, 776, 760, 762, 779, 769, 778, 775, 768, 777, 777, 785, 782, 785]
compiled, sum of squares
  run: [309, 325, 319, 320, 330, 353, 309, 335, 329, 328, 318, 315, 304, 312, 339, 364, 315, 338, 309, 333]
  assigned..succeeded: [194, 207, 202, 194, 206, 213, 190, 212, 199, 198, 205, 200, 191, 198, 206, 206, 197, 211, 199, 203]
  running..succeeded: [159, 176, 167, 160, 174, 179, 156, 180, 165, 164, 172, 164, 157, 164, 172, 172, 162, 177, 166, 164]
```

Raw, second run:

```
uptime before: load averages 11.16 13.74 12.47; after: 9.93 12.93 12.25
Python, does nothing
  run: [283, 271, 276, 251, 256, 266, 262, 262, 274, 274, 251, 269, 273, 259, 266, 265, 252, 259, 259, 247]
  assigned..succeeded: [145, 149, 136, 131, 130, 136, 138, 136, 138, 132, 135, 145, 141, 135, 140, 137, 132, 128, 133, 132]
  running..succeeded: [106, 113, 101, 97, 97, 103, 104, 103, 102, 97, 98, 114, 102, 101, 109, 101, 97, 94, 100, 98]
compiled, does nothing
  run: [266, 257, 269, 379, 278, 273, 273, 270, 287, 267, 289, 284, 264, 277, 274, 257, 268, 278, 273, 260]
  assigned..succeeded: [141, 144, 154, 170, 141, 140, 144, 143, 150, 144, 141, 146, 137, 137, 151, 134, 135, 146, 154, 140]
  running..succeeded: [104, 110, 116, 117, 110, 106, 109, 112, 110, 113, 104, 112, 105, 101, 114, 101, 101, 111, 114, 105]
Python, sum of squares
  run: [960, 941, 928, 946, 961, 967, 936, 965, 944, 920, 934, 968, 927, 932, 945, 929, 969, 950, 939, 943]
  assigned..succeeded: [835, 824, 810, 823, 832, 818, 810, 824, 821, 791, 812, 820, 808, 806, 807, 794, 825, 822, 807, 823]
  running..succeeded: [797, 792, 772, 782, 800, 779, 776, 789, 786, 760, 775, 781, 777, 773, 769, 759, 791, 787, 772, 786]
compiled, sum of squares
  run: [336, 334, 325, 320, 372, 330, 322, 384, 331, 353, 313, 324, 321, 305, 327, 338, 319, 341, 322, 314]
  assigned..succeeded: [225, 208, 208, 196, 216, 199, 193, 255, 212, 214, 198, 200, 188, 189, 194, 192, 197, 212, 191, 195]
  running..succeeded: [192, 174, 173, 163, 181, 163, 162, 218, 174, 167, 164, 168, 157, 154, 161, 158, 162, 178, 158, 162]
```

## Go

Apple M4 Pro, 14 cores, 24 GiB, macOS 27.3.1 (26C91), go1.25.0 darwin/arm64, Python 3.12.13.
**The machine was busy with other builds**: load average 17.6 at the start and 17.9 at the end. Read the numbers as
comparisons, taken in turns, not as what an idle machine gives.

```sh
SDK_GO_MEASURE=1 OSTRO_BIN=$BIN OSTRO_TEST_PYTHON=$PY go test -count=1 -run TestMeasure -v -timeout 30m .
```

Milliseconds by the core's clock. "task" is `task_running` to `task_succeeded`. "run" is `run_created` to
`run_finished`, and includes the start of the agent and its runner host, as every run here is a local run of its own.
The Go tasks are in `testdata/bench/`, the Python ones in `testdata/bench.py`.

| | Python task | Go task |
| --- | --- | --- |
| does nothing, task, median of 20 | 100.0 | 104.0 |
| does nothing, run, median of 20 | 300.5 | 308.5 |
| sum of squares to 20,000,000, task, median of 20 | 728.5 | 111.0 |
| sum of squares, run, median of 20 | 934.5 | 312.0 |
| sum one column of a table of 900,000 rows, 51,194,450 bytes of JSON lines, task, median of 5 | 6131 | 1632 |

What this says:

- **A compiled task that does nothing is no faster than a Python one** (104 against 100 ms). The bare command,
  outside the platform, takes 4.7 ms (median of 20, below), so almost all of the 100 ms is the platform's handling of
  an attempt, the same for both. Where in it the time goes was not looked into.
- With work to do, the whole task takes 6.6 times less on the sum and 3.8 times less on the table.

The sum is taken modulo 2^63, as the exact one does not fit a value. Go wrote 1112348015639791488, which is
n(n+1)(2n+1)/6 modulo 2^63. The run driver decodes values as floats, so what it saw of the two runs shows only that
they agree to 53 bits; Python's loop, run by itself, gives the same 1112348015639791488 exactly. Both read the same
table, written by one Python task, and gave 101249887500.0.

Raw:

```
py_noop     task ms: [162 105 1167 104 102 105 108 99 99 92 101 87 95 114 95 97 93 90 109 91]
py_noop     run  ms: [392 318 1406 311 310 318 317 289 293 288 330 293 289 327 292 303 298 291 297 273]
go_noop     task ms: [108 150 142 123 104 108 112 96 102 106 99 102 100 102 98 103 104 104 110 108]
go_noop     run  ms: [368 463 412 343 319 320 303 309 336 310 300 308 295 304 282 294 298 297 309 303]
py_squares  task ms: [733 731 745 724 727 759 733 748 722 716 722 745 731 724 695 735 715 719 730 696]
py_squares  run  ms: [934 913 935 926 1053 949 936 955 928 919 906 969 968 930 894 941 942 950 923 886]
go_squares  task ms: [102 111 103 105 102 122 113 109 105 102 111 129 118 115 116 124 126 117 108 107]
go_squares  run  ms: [304 311 301 296 286 342 324 316 310 282 331 351 315 308 307 339 325 316 299 313]
sum_python  task ms: [6082 6019 6131 6252 6149]
sum_python  run  ms: [13514 13471 13710 13817 14340]   (both sums and the making of the table)
sum_go      task ms: [1598 1666 1620 1689 1632]
```

The bare command (`bench ostro task noop` with the contract's variables, 20 times, timed around the process with
Python's `subprocess.run`), ms: `[5.3 5.2 4.7 3.9 5.2 3.8 6.3 4.1 4.8 5.6 4.2 4.6 4.0 4.9 4.7 4.6 4.2 5.7 5.0 4.4]`.
