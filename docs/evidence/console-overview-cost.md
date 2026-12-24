# What a page of the console costs a node

**Result: the overview of 5,000 unfinished runs of 20 tasks is 990,700 bytes before compression and takes 11.4 ms to
build at the median, 12.0 ms at the slowest of 21.** Two later rounds had 12.7 and 12.1 ms at the slowest. The
measurement asserts two bounds for this case, 1 MiB and 50 ms. The build is time in the node's main loop, which also
folds the journal and, on the leader, decides ([0015](../adr/0015-console.md)). The largest case measured, with task ids
and agent names of 250 bytes, the longest reasons and 24 spans on every row, is 8,554,850 bytes (8.5 MB); it is printed,
not asserted. The size with long task ids alone was not measured.

## The overview

The state: 5,000 unfinished runs of 20 tasks, 501 flows with cron schedules, 50 agents, one limit, 200 ended runs, names
of about 25 bytes. The overview lists 500 unfinished runs and the 200 ended ones.

| Case | Bytes | Spans a row | Median | Slowest of 21 |
| --- | --- | --- | --- | --- |
| (i) 5,000 runs of 20 tasks | 990,700 | 17 to 20 | 11.4 ms | 12.0 ms |
| (i), but every task is ready and held back | 804,873 | 20 | 30.7 ms | 31.8 ms |
| (ii) every row at the cap of spans | 1,304,600 | 24 | 12.4 ms | 13.0 ms |
| (iii) as (ii), with task ids and agent names of 250 bytes and the longest reasons | 8,554,850 | 24 | 14.5 ms | 16.2 ms |

In (iii) the names of tasks and agents inside the spans are 7,758,600 of the bytes (measured with a temporary change;
neither it nor its raw output was kept).

## A run's page and a flow's page

What holds ready tasks back is worked out once and kept for a moment; "first" is a page that has to work it out, "then"
one that finds it. All 5,000 runs are of the one flow whose page is measured. Medians, from the same run as above:

| Page | Usual state (i) | Every task ready and held back |
| --- | --- | --- |
| a run: first, then | 5.0 ms, 0.007 ms | 19.2 ms, 0.007 ms |
| a flow: first, then | 7.5 ms, 2.6 ms | 23.9 ms, 4.7 ms |
| a run that ended | 0.008 ms | 0.008 ms |

Two later rounds, on the code with the listener, gave the same sizes, and for the overview (median, slowest):

| Code | (i) | Every task ready and held back | (ii) | (iii) |
| --- | --- | --- | --- | --- |
| `0c2f735` | 11.3 ms, 12.7 ms | 29.5 ms, 31.0 ms | not kept | not kept |
| `e95bc66` | 11.9 ms, 12.1 ms | 30.2 ms, 30.4 ms | 12.4 ms, 13.0 ms | 14.1 ms, 14.6 ms |

The other pages of the round on `e95bc66`, medians: a run's page 4.8 ms, then 0.007 ms, in (i), and 18.8 ms, then
0.007 ms, with every task ready and held back; a flow's page 7.7 ms, then 2.7 ms, and 24.1 ms, then 5.0 ms.

## Compression

| What | Before | After | Time |
| --- | --- | --- | --- |
| (i), `gzip -6` on the encoded message | 990,700 | 52,342 | not measured |
| (iii), likewise | 8,554,850 | 121,688 | not measured |
| the listener's gzip, default level (used in `0c2f735`), on a made-up overview | 787,850 | 152,482 | 10.9 ms, slowest 13.0 |
| the same at the fastest level (used since `e95bc66`) | 787,850 | 187,846 | 1.3 ms, slowest 1.8 |

The listener compresses outside the node's main loop. For the same made-up overview (700 rows of 18 spans) it copies
the message in 0.43 ms and encodes it in 0.37 ms. The made-up one compresses less well than (i); why was not looked
into.

## From the running stack

The local stack (`compose.yaml`) with two flows, two agents and no unfinished run. The first server was asked over
HTTP/1.1 on the same machine, 21 times each way, with a new connection every time:

| Build | gzip level | Ended runs listed | The server asked | Load average | `GetOverview` | Bytes | Median | Slowest |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `0c2f735` | default | 23 | a standby | 5.4 | plain | 5,475 | 1.3 ms | 7.3 ms |
| | | | | | with gzip | 1,951 or 1,954 | 1.3 ms | 1.5 ms |
| `e95bc66` | fastest | 10 | the leader | 4.1 | plain | 2,610 | 1.3 ms | 2.9 ms |
| | | | | | with gzip | 1,191 to 1,194 | 1.3 ms | 1.6 ms |

The two builds list different runs, so their sizes do not compare the levels; the app's files below do.

The time is `curl`'s, from its start to the last byte. Most of these were answered with an overview built for one
before, as the freshness rule has it. The command, with `identity` or `gzip` for `$ENCODING`, run 21 times:

```sh
printf '\0\0\0\0\0' | curl -s --data-binary @- -H 'Origin: http://localhost:7481' -H "Accept-Encoding: $ENCODING" \
    -H 'Content-Type: application/grpc-web+proto' -o /dev/null -w '%{size_download} %{time_total}\n' \
    http://localhost:7481/ostro.console.v1.Console/GetOverview
```

Raw output, bytes and seconds, in the order asked:

```text
0c2f735, identity
  5475 0.004447   5475 0.001915   5475 0.007289   5475 0.001545   5475 0.001316   5475 0.001221
  5475 0.001323   5475 0.001237   5475 0.001286   5475 0.001341   5475 0.001407   5475 0.001401
  5475 0.001335   5475 0.001366   5475 0.001154   5475 0.001230   5475 0.002429   5475 0.001173
  5475 0.001228   5475 0.001212   5475 0.001133
0c2f735, gzip
  1954 0.001502   1954 0.001243   1954 0.001248   1954 0.001379   1954 0.001212   1951 0.001332
  1954 0.001248   1954 0.001549   1954 0.001466   1954 0.001335   1954 0.001308   1954 0.001176
  1954 0.001451   1954 0.001226   1954 0.001335   1954 0.001415   1954 0.001526   1954 0.001164
  1954 0.001175   1954 0.001151   1954 0.001319
e95bc66, identity
  2610 0.002895   2610 0.001597   2610 0.001515   2610 0.001374   2610 0.001431   2610 0.001180
  2610 0.001329   2610 0.001436   2610 0.001437   2610 0.001183   2610 0.001314   2610 0.001220
  2610 0.001354   2610 0.001090   2610 0.001125   2610 0.001071   2610 0.001301   2610 0.001145
  2610 0.001343   2610 0.001350   2610 0.001250
e95bc66, gzip
  1192 0.001370   1193 0.001215   1194 0.001327   1193 0.001145   1194 0.001511   1193 0.001342
  1194 0.001315   1193 0.001310   1194 0.001344   1194 0.001370   1194 0.001500   1194 0.001252
  1193 0.001319   1193 0.001223   1194 0.001327   1194 0.001103   1194 0.001628   1193 0.001397
  1193 0.001257   1194 0.001284   1191 0.001266
```

The built app is 1,036,702 bytes in the image, and its files are the same in both builds:

| File | Plain | gzip in `0c2f735` (default) | gzip in `e95bc66` (fastest) |
| --- | --- | --- | --- |
| the script every page loads | 659,365 | 209,127 | 269,248 |
| the graph's script, for a page with a graph | 234,451 | 78,848 | 99,532 |
| the styles every page loads | 27,123 | 7,184 | 9,428 |
| the graph's styles | 16,454 | 3,415 | 4,341 |

A browser keeps these files, so it pays for them once a build. The commands, the second for each file under `assets/`
and both encodings, and what they printed, in `0c2f735` and then in `e95bc66`:

```text
$ docker run --rm ostro-play:local du -sb /usr/share/ostro/console
1036702	/usr/share/ostro/console
$ curl -s -H "Accept-Encoding: $ENCODING" -o /dev/null -w "$ENCODING %{size_download} $FILE\n" \
    http://localhost:7481/$FILE
identity 16454 assets/FlowGraph-Bn0OnW5n.css
gzip 3415 assets/FlowGraph-Bn0OnW5n.css
identity 234451 assets/FlowGraph-ENcqfJ0S.js
gzip 78848 assets/FlowGraph-ENcqfJ0S.js
identity 659365 assets/index-DxUW2_V9.js
gzip 209127 assets/index-DxUW2_V9.js
identity 27123 assets/index-yIYWPtnG.css
gzip 7184 assets/index-yIYWPtnG.css

1036702	/usr/share/ostro/console
identity 16454 assets/FlowGraph-Bn0OnW5n.css
gzip 4341 assets/FlowGraph-Bn0OnW5n.css
identity 234451 assets/FlowGraph-ENcqfJ0S.js
gzip 99532 assets/FlowGraph-ENcqfJ0S.js
identity 659365 assets/index-DxUW2_V9.js
gzip 269248 assets/index-DxUW2_V9.js
identity 27123 assets/index-yIYWPtnG.css
gzip 9428 assets/index-yIYWPtnG.css
```

## Method

`cargo test --release -p ostro-server --locked -- --ignored --nocapture overview_of_5000`: a test at the end of
`crates/server/src/views.rs` that fills a state in memory and times each page 21 times. No database and no network.
Apple M4 Pro, 14 cores, rustc 1.100.0, 2026-12-24.

- The first two tables were measured by the author of the pages on the code committed as `c594e4c`, at a load average of
  5 to 8; the sizes after `gzip -6` by the same, in the round of that work before, on messages of the same size; no raw
  output of these was kept.
- The second round and the listener's numbers were measured by the author of the listener on the code committed as
  `0c2f735`, with other programs running (load about 4). The made-up overview was a throwaway test that was not kept,
  so no command repeats it. It timed each step 21 times, both levels on the same message; the level was then changed.
- The third round was measured by the author of the listener on the code committed as `e95bc66`, at a load of about 4.
- The numbers from the running stack were measured by the author of this file, with the commands given there.

The raw output of the measurement is the lines the test prints. They are quoted here as they were kept (`µ` written as
`u`). Of the first two tables:

```text
(ii) every row at the cap of spans: 1304600 bytes, Some(24) to Some(24) spans a row
  median and slowest of 21, the overview: (12.4205ms, 12.962542ms)
  what holds tasks back, alone: (4.765583ms, 4.9865ms)
  a run's page: (4.947ms, 5.127625ms) alone, (7.833us, 10.792us) after
  its flow's page: (8.151208ms, 11.416042ms) alone, (2.907916ms, 3.116458ms) after
  an ended run's page: (9.583us, 25.916us)
(iii) and the longest names and reasons: 8554850 bytes, Some(24) to Some(24) spans a row
  median and slowest of 21, the overview: (14.526292ms, 16.236916ms)
  what holds tasks back, alone: (5.144541ms, 5.216417ms)
  a run's page: (4.872583ms, 5.157917ms) alone, (12.25us, 14.667us) after
  its flow's page: (9.949833ms, 10.344542ms) alone, (4.700791ms, 5.064792ms) after
  an ended run's page: (14.167us, 29.292us)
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

Of the second round, of which cases (ii) and (iii) were not kept, and of the listener:

```text
(i) 5,000 runs of 20 tasks: 990700 bytes
  the overview: (11.318791ms, 12.652708ms)
  what holds tasks back, alone: (4.591792ms, 4.697333ms)
  a run's page: (4.624708ms, 4.766416ms) alone, (6.917us, 9.167us) after
  its flow's page: (7.079375ms, 7.540334ms) alone, (2.441083ms, 2.5595ms) after
  an ended run's page: (7.166us, 17.958us)
(i), but every task is ready and held back: 804873 bytes
  the overview: (29.453625ms, 31.043667ms)
  what holds tasks back, alone: (17.990709ms, 18.683625ms)
  a run's page: (18.019959ms, 18.804625ms) alone, (6.792us, 11.416us) after
  its flow's page: (22.762959ms, 24.209625ms) alone, (4.880541ms, 5.575666ms) after
  an ended run's page: (7.708us, 21.792us)
the listener, a made-up overview of 700 rows with 18 spans each: 787850 bytes
  copy (426.167us, 677.459us)
  encode (365.958us, 470.5us)
  gzip, default level: 152482 bytes (10.851875ms, 13.019416ms)
  gzip, fastest level: 187846 bytes (1.318584ms, 1.753834ms)
```

Of the third round:

```text
(i) 5,000 runs of 20 tasks: 990700 bytes
  the overview: (11.926375ms, 12.125458ms)
  what holds tasks back, alone: (4.810584ms, 4.902458ms)
  a run's page: (4.842792ms, 4.98625ms) alone, (7.084us, 10.25us) after
  its flow's page: (7.6545ms, 8.176833ms) alone, (2.690042ms, 3.120708ms) after
  an ended run's page: (7.542us, 16us)
(i), but every task is ready and held back: 804873 bytes
  the overview: (30.152291ms, 30.425292ms)
  what holds tasks back, alone: (18.913125ms, 19.394667ms)
  a run's page: (18.793084ms, 19.893792ms) alone, (7.209us, 11.417us) after
  its flow's page: (24.143459ms, 25.358417ms) alone, (4.980792ms, 5.309083ms) after
  an ended run's page: (7.417us, 15.292us)
(ii) every row at the cap of spans: 1304600 bytes
  the overview: (12.368125ms, 13.032ms)
(iii) and the longest names and reasons: 8554850 bytes
  the overview: (14.115541ms, 14.635625ms)
```

## What this does not show

- A node under load: nothing else ran in the loop while the pages were built. How a leader's decisions slow down while
  browsers read was not measured.
- 5,000 runs over the wire. The stack's overview is small.
- The browser's side: how long the app takes to read and draw such an overview.
- The memory of what a node remembers of ended runs: about 60 MB at worst, or 250 MB if every run carries 64 KiB of
  small parameter values, is reasoned and not measured.
- Other machines.
