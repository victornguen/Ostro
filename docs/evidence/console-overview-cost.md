# What a page of the console costs a node

**Result: the overview of 5,000 unfinished runs of 20 tasks is 990,700 bytes before compression and takes 11.4 ms to
build at the median, 12.0 ms at the slowest of 21.** The measurement asserts two bounds for this case, 1 MiB and 50 ms.
The build is time in the node's main loop, which also folds the journal and, on the leader, decides
([0015](../adr/0015-console.md)). Task ids of 250 bytes make the overview 8.5 MB; that case is printed, not asserted.

## The overview

The state: 5,000 unfinished runs of 20 tasks, 501 flows with cron schedules, 50 agents, one limit, 200 ended runs, names
of about 25 bytes. The overview lists 500 unfinished runs and the 200 ended ones.

| Case | Bytes | Spans a row | Median | Slowest of 21 |
| --- | --- | --- | --- | --- |
| (i) 5,000 runs of 20 tasks | 990,700 | 17 to 20 | 11.4 ms | 12.0 ms |
| (i), but every task is ready and held back | 804,873 | 20 | 30.7 ms | 31.8 ms |
| (ii) every row at the cap of spans | 1,304,600 | 24 | 12.4 ms | 13.0 ms |
| (iii) and names of 250 bytes and the longest reasons | 8,554,850 | 24 | 14.5 ms | 16.2 ms |

In (iii) the names of tasks and agents inside the spans are 7,758,600 of the bytes (measured with a temporary change,
not kept).

## A run's page and a flow's page

What holds ready tasks back is worked out once and kept for a moment; "first" is a page that has to work it out, "then"
one that finds it. All 5,000 runs are of the one flow whose page is measured. Medians, from the same run as above:

| Page | Usual state (i) | Every task ready and held back |
| --- | --- | --- |
| a run: first, then | 5.0 ms, 0.007 ms | 19.2 ms, 0.007 ms |
| a flow: first, then | 7.5 ms, 2.6 ms | 23.9 ms, 4.7 ms |
| a run that ended | 0.008 ms | 0.008 ms |

A second round, on the code with the listener, gave for the overview 11.3 ms (slowest 12.7) in (i) and 29.5 ms (31.0)
with every task ready and held back, and the same sizes.

## Compression

| What | Before | After | Time |
| --- | --- | --- | --- |
| (i), `gzip -6` on the encoded message | 990,700 | 52,342 | not measured |
| (iii), likewise | 8,554,850 | 121,688 | not measured |
| the listener's gzip, default level (used in `0c2f735`), on a made-up overview | 787,850 | 152,482 | 10.9 ms, slowest 13.0 |
| the same at the fastest level | 787,850 | 187,846 | 1.3 ms, slowest 1.8 |

The listener compresses outside the node's main loop. For the same made-up overview (700 rows of 18 spans) it copies
the message in 0.43 ms and encodes it in 0.37 ms. The made-up one compresses less well than (i); why was not looked
into.

## From the running stack

The local stack (`compose.yaml`) built from `0c2f735`, whose gzip is at the default level, with two flows, two agents,
no unfinished run and 22 that ended, asked over HTTP/1.1 on the same machine, 21 times each, a new connection every time
(load about 4):

| `GetOverview` | Bytes of the answer | Median | Slowest |
| --- | --- | --- | --- |
| plain | 5,229 | 0.9 ms | 4.1 ms |
| with `Accept-Encoding: gzip` | 1,874 or 1,875 | 0.9 ms | 1.2 ms |

Most of these were answered with an overview built for one before, as the freshness rule has it. The bytes can be asked
for again with

```sh
printf '\0\0\0\0\0' | curl -s --data-binary @- -H 'Origin: http://localhost:7481' -H 'Accept-Encoding: gzip' \
    -H 'Content-Type: application/grpc-web+proto' -o /dev/null -w '%{size_download}\n' \
    http://localhost:7481/ostro.console.v1.Console/GetOverview
```

The built app is 1,036,702 bytes in the image (`du -sb /usr/share/ostro/console`). Its largest file, the script every
page loads, is 659,365 bytes, and 209,127 as the listener sends it with gzip; the graph's, which only a page with a
graph loads, 234,451 and 78,848.

## Method

`cargo test --release -p ostro-server --locked -- --ignored --nocapture overview_of_5000`: a test at the end of
`crates/server/src/views.rs` that fills a state in memory and times each page 21 times. No database and no network.
Apple M4 Pro, 14 cores, rustc 1.100.0, 2026-12-24.

- The first two tables were measured by the author of the pages on the code committed as `c594e4c`, at a load average of
  5 to 8; the sizes after `gzip -6` by the same, in the round of that work before, on messages of the same size.
- The second round and the listener's numbers were measured by the author of the listener on the code committed as
  `0c2f735`, with other programs running (load about 4). The made-up overview was a throwaway test that was not kept,
  so no command repeats it.
- The numbers from the running stack were measured by the author of this file, with a short script
  that made the requests, and `curl` for the app's files.

Raw output of the first two tables, for the cases they show (`µ` written as `u`):

```text
(ii) every row at the cap of spans: 1304600 bytes, Some(24) to Some(24) spans a row
  median and slowest of 21, the overview: (12.4205ms, 12.962542ms)
(iii) and the longest names and reasons: 8554850 bytes, Some(24) to Some(24) spans a row
  median and slowest of 21, the overview: (14.526292ms, 16.236916ms)
(i), but every task is ready and held back: 804873 bytes, Some(20) to Some(20) spans a row
  median and slowest of 21, the overview: (30.722375ms, 31.779334ms)
  what holds tasks back, alone: (19.816333ms, 20.408208ms)
  a run's page: (19.230083ms, 19.8495ms) alone, (7.25us, 11.833us) after
  its flow's page: (23.930583ms, 24.693292ms) alone, (4.733625ms, 4.999625ms) after
  an ended run's page: (7.958us, 17.833us)
(i) 5,000 runs of 20 tasks: 990700 bytes, Some(17) to Some(20) spans a row
  median and slowest of 21, the overview: (11.386875ms, 12.019125ms)
  what holds tasks back, alone: (4.931833ms, 5.034083ms)
  a run's page: (4.96525ms, 5.17775ms) alone, (7.334us, 9.917us) after
  its flow's page: (7.538917ms, 7.90175ms) alone, (2.578417ms, 2.757125ms) after
  an ended run's page: (7.667us, 17.334us)
```

## What this does not show

- A node under load: nothing else ran in the loop while the pages were built. How a leader's decisions slow down while
  browsers read was not measured.
- 5,000 runs over the wire. The stack's overview is small.
- The browser's side: how long the app takes to read and draw such an overview.
- The memory of what a node remembers of ended runs.
- Other machines.
