# What task logs cost

**Result: at 100 short tasks a second, no slowdown of starts that the change caused is shown, and none is ruled out.**
The one run with storage settings before the change had a median of 177 ms from `TaskReady` to `TaskRunning`. Of the 21
runs since with the store and 8 places, 15 had 92 to 109 ms, two of an earlier build 223 and 224 ms, and four 301 to 429
ms. In the last three rounds the median was 94, 109 and 301 ms with storage settings and 88, 88 and 89 ms without, with
the store on the same machine. **That store did not keep up:** 1,877 to 2,566 of 3,000 logs waited on the worker's disk
at the worst moment. **With kept connections a backlog of 5,000 logs held 7 connections and was gone in 7 s; with a
connection for each request it used up the machine's 16,384 local ports and took 37 s.**

Measured on 2026-12-27. Decision: [0019](../adr/0019-task-logs.md). Every run is in
[the raw output](raw/task-logs-cost.txt), in groups in the order run.

## How it was run

| | |
| --- | --- |
| Machine | Apple M4 Pro, 14 cores (10 performance, 4 efficiency), 24 GiB |
| System | macOS 27.3.1, rustc 1.100.0, release builds, Docker 29.10.2 |
| Journal | `postgres:17-alpine` in a container on the same machine, `fsync` and `synchronous_commit` on |
| Store | `rustfs/rustfs:1.0.1` in a container on the same machine, a new versioned bucket for each run |

```sh
REAL_RATE=100 REAL_SECONDS=30 REAL_AGENTS=1 REAL_CAPACITY=200 \
  cargo test --release -p ostro-server --locked --test start_rate -- --nocapture
```

A run is 3,000 empty tasks of the Task SDK in 30 s, for one agent of 200 places; each has a log. "With the store" means
that the five `OSTRO_S3_*` settings were set, "in memory" that they named a throwaway HTTP server that is not in the
repository. "Median" and "95th" are of the time from `TaskReady` to `TaskRunning`, by the core's clock. "Waiting" is the
most cursor files seen in the agent's `logs` directory, counted every 2 s.

A desktop was in use on the machine and other containers ran on it. The load average before each run is in the raw
output; it was between 4.6 and 18. The four slow runs of the 19 above are about three times slower than others of the
same kind. None of the four runs without storage settings since the change was slow. That is too few to tell whether
storage is the cause, and it was not looked into.

## Starts, before and after

In ms. Each value is one run, in the order run.

| Build | Setting | Median | 95th |
| --- | --- | --- | --- |
| before the change, `a2023bd` | no storage | 182 | 309 |
| before the change, `a2023bd` | store | 177 | 315 |
| an earlier build of the change | no storage | 98 | 148 |
| an earlier build of the change | store | 224, 223 | 5,210, 486 |
| an earlier build of the change | in memory | 103, 91 | 400, 141 |
| the next build, `end` stored once | store | 100, 109, 95 | 148, 166, 150 |
| the next build, `end` stored once | in memory | 88 | 144 |
| as committed, `8e2c5ad` | store | 96, 92 | 150, 142 |

The run with 5,210 ms began at a load of 18, right after a build. There is one run of each kind before the change, made
half an hour before the first of the others, and none was repeated later. The runs after it are faster also without
storage settings, where the change does next to nothing, so that difference is no gain of the change's.

## Kept connections

The commit that adds this file, in turns: as it is, with the line that looks for a kept connection switched off, and as
it is without storage settings. "Closed" is the most connections to the store in TIME_WAIT, each of which holds a local
port.

| | Median | 95th | Waiting | Closed |
| --- | --- | --- | --- | --- |
| connections kept | 109, 301, 94 | 191, 482, 147 | 2,008, 2,566, 1,877 | 15, 11, 17 |
| a connection for each request | 98, 95, 325 | 145, 146, 632 | 2,063, 2,150, 2,845 | 4,288, 4,219, 1,259 |
| no storage | 89, 88, 88 | 134, 138, 133 | | |

One run of each of the first two kinds was made before these, with 94 and 97 ms, 146 and 148 ms, 1,900 and 2,287
waiting; its sockets could not be read. Keeping connections changed neither the starts nor the backlog by more than the
runs differ among themselves. What it changes is the ports.

The backlog alone, without tasks: 5,000 logs of one line that an earlier agent left, shipped to a store in memory. One
run each.

| | Gone after | Most connections open | Most closed |
| --- | --- | --- | --- |
| connections kept | 7 s | 7 | 0 |
| a connection for each request | 37 s | 7 | 16,333 |

In the second the agent said "Can't assign requested address (os error 49)" and shipped almost nothing for about 20 s.
The machine has 16,384 such ports (49152 to 65535) and keeps one for 30 s after its connection is closed. Whatever else
connects to the same store in that time finds no port either.

## 8 places or 32

In turns, with a build in which 24 of 32 places, and 6 of 8, were for logs of attempts that are over. With the store.

| Places | Median | 95th | Waiting |
| --- | --- | --- | --- |
| 8 | 95, 315, 97, 95, 429, 94 | 145, 553, 150, 146, 979, 150 | 2,149, 2,949, 2,190, 2,036, 2,787, 2,229 |
| 32 | 103, 570, 103, 171, 100, 121 | 168, 2,275, 202, 536, 152, 205 | 1,451, 2,198, 1,297, 1,848, 1,624, 1,184 |

## Syncing a chunk's range before it is sent

Variants that were not kept; their code is not in the repository.

| Variant | Setting | Median | 95th | Waiting |
| --- | --- | --- | --- | --- |
| synced one at a time | store | 113, 505, 132, 128 | 205, 1,420, 230, 208 | 1,220 (last run) |
| synced one at a time | in memory | 135 | 226 | not kept |
| synced up to 8 at once | store | 1,000 | 3,791 | 1,709 |
| synced up to 8 at once | in memory | 4,708 | 8,990 | 403 |

## What was not measured

- Linux, where a sync, a closed connection and the number of ports are all different.
- A real S3 service: neither its time for a request nor what a chunk costs there.
- Reading a log through the console.
- Long logs, or tasks that print much: every log here is a line or none.
- An upload beside a backlog on a slow link. That one succeeds on this machine is a test
  (`a_backlog_takes_few_connections_and_an_upload_beside_it_succeeds`), not a measurement.
