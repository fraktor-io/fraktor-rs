# Rust Actor Runtime Comparison Benchmarks

English | [日本語](README.ja.md)

Compares `fraktor-rs` (classic and typed, on `std` and Tokio workers) against four external Rust actor implementations (Actix, Ractor, Kameo, and Xtra). `benchmarks/actor-compare` maintains its own Cargo workspace and `Cargo.lock`.

Unmaintained crates (Bastion, Riker, and Axiom) were removed because their dependencies carry unpatched vulnerabilities (#2416).

In the initial baseline run (43 default cases at the time, including Bastion, Riker, and Axiom, measured 5 times each), there were 0 received-count mismatches, 0 send failures, and 0 timeouts. Across the four `fraktor` configurations, median round-trip latency was 1.550–1.960 µs and single-sender throughput was 1.748–2.035M msg/s. The current default suite covers 32 cases (8 implementations × 4 scenarios).

## Benchmark policy and CI

This repository separates benchmarks into two tiers.

- Per-PR deterministic single-threaded regression tracking lives in [`benchmarks/codspeed`](../codspeed/README.md), where [`.github/workflows/codspeed.yml`](../../.github/workflows/codspeed.yml) runs `fraktor-rs` hot paths in CodSpeed `simulation` mode.
- Multithreaded cross-runtime wall-clock comparisons live in `benchmarks/actor-compare`.

[`.github/workflows/bench-actor-compare.yml`](../../.github/workflows/bench-actor-compare.yml) guards `benchmarks/actor-compare` against compile and runtime bit-rot and measures it, on a daily UTC schedule and on `workflow_dispatch`. The workflow runs only on GitHub-hosted `ubuntu-latest` runners and does not block pull requests or merge queues. It runs two checks and the full suite, then a smoke run and a full run of the [memory and CPU measurement](#memory-usage-and-cpu-load):

```sh
cargo bench --manifest-path benchmarks/actor-compare/Cargo.toml --locked -- --test
cargo deny --config deny.toml --workspace --locked --manifest-path benchmarks/actor-compare/Cargo.toml check licenses bans sources
cargo bench --manifest-path benchmarks/actor-compare/Cargo.toml --locked
cargo run --release --locked --manifest-path benchmarks/actor-compare/Cargo.toml --bin resource_compare -- --smoke --output "$RUNNER_TEMP/resource-smoke.json"
cargo run --release --locked --manifest-path benchmarks/actor-compare/Cargo.toml --bin resource_compare -- --output "$RUNNER_TEMP/actor-compare/resource-results.json"
```

Each run shows its results as [statistics tables](#statistics-tables) on the run page and uploads them as the `actor-compare-results` artifact, kept for 90 days: the tables (`summary.md`), the figures (`results.json`), the output of `resource_compare` (`resource-results.json`) and Criterion's JSON files (`criterion/`). Criterion's HTML report is not produced, because this crate builds Criterion without `html_reports`. If the benchmark fails, a case is missing, malformed or unknown, or the memory and CPU results are missing or incomplete, the run fails and shows no tables. Failed memory and CPU trials also fail the run, but the tables show them as KO. [`xtask bench-report`](../../tools/xtask/README.md#benchmark-results) builds the tables and holds its list of implementations and scenarios, so a change to the suite needs the same change there.

Figures from these shared runners are for reference. Their hardware and load change from run to run, so do not compare them with the [table below](#initial-baseline-medians-and-ranges), which was measured by hand on an Apple M4 Pro.

## Running

Run from the repository root, on a machine with no other heavy work running:

```sh
scripts/bench_actor_compare.sh --locked -- --test
scripts/bench_actor_compare.sh --locked
scripts/bench_actor_compare.sh --locked -- '^ping_pong/fraktor_'
```

`--test` executes one batch per case and verifies message delivery and shutdown. Criterion output is written to `benchmarks/actor-compare/target/criterion/`. Prefixing `ACTOR_COMPARE_REVERSE=1` reverses the execution order of implementations within each scenario.

## Statistics Tables

`xtask bench-report` writes one table per metric with one row per implementation, for the Criterion results and for the [memory and CPU results](#memory-usage-and-cpu-load) alike. `results.json` holds the same columns as fields. The columns follow Gatling's STATISTICS table:

| Column | Field | Definition |
| --- | --- | --- |
| Total | `total` | Samples taken (`N`): Criterion samples, or trials of `resource_compare`. |
| OK, KO | `ok`, `ko` | Samples that succeeded and failed. Only OK samples enter the columns below. |
| % KO | `ko_pct` | `KO / Total * 100`. |
| Req/s | `req_per_s` | Operations per second (round trips, messages or actors) at the mean time per operation. `—` (`null`) for metrics without a rate: heap and allocations per actor, peak heap, heap left after the stop, maximum RSS, and idle CPU. |
| Min, Max | `min`, `max` | Smallest and largest sample. |
| p50, p75, p90, p95, p99 | `p50` to `p99` | Percentiles by **linear interpolation between the closest ranks**: the value at rank `(N - 1) * p / 100` of the sorted samples, counted from 0. p50 is the median. |
| Mean | `mean` | Arithmetic mean. |
| Std Dev | `stddev` | **Sample** standard deviation (divisor `N - 1`), not the population's (divisor `N`). `—` for a single sample. |

Criterion defines its percentiles and standard deviation the same way. Both reports compile one source file for these figures, [`sample_statistics.rs`](../../tools/xtask/xtask/src/sample_statistics.rs).

- With `N` samples, percentiles above `100 * (N - 2) / (N - 1)` lie between the two largest samples: p95 and p99 for Criterion's 15 samples, p99 for 30 trials.
- For Ping-Pong and Spawn/Stop (time), p90 to Max are the slow tail. For Single Sender and 4 Senders (M msg/s), higher is better, so p90 to Max are the fast end and Min is the slowest sample.
- A Criterion sample is the mean of many batches, so the percentiles describe the spread of samples, not the latency of single messages.
- In the throughput tables, Mean is the mean of the rates. Req/s is the rate at the mean time, which is slightly lower.
- A Criterion case stops at the first failed operation, so its rows always have `KO = 0`; a failed run has no tables.
- `median`, `low` and `high` in the Criterion part of `results.json` are Criterion's estimate of the median and its 95% confidence interval.

## Memory Usage and CPU Load

`resource_compare` measures the memory and the CPU time of the same 8 implementations with the same backends and scenarios as the benchmark. Run it on an otherwise idle machine, from the repository root:

```sh
cargo run --release --locked --manifest-path benchmarks/actor-compare/Cargo.toml --bin resource_compare -- --output resource-results.json
cargo run --release --locked --manifest-path benchmarks/actor-compare/Cargo.toml --bin resource_compare -- --smoke --output resource-results.json
cargo run --release --locked --manifest-path benchmarks/actor-compare/Cargo.toml --bin resource_compare -- --impl actix
```

| Option | Effect |
| --- | --- |
| none | 30 trials per implementation, each with 1,000 actors and 200 ms idle; takes about 2 to 3 minutes. Prints every table and writes the JSON. |
| `--smoke` | 5 trials with 16 actors, 50 ms idle and 1 batch per workload; takes seconds. It shows that the measurement works; its figures mean nothing. |
| `--output <path>` | Where to write the JSON; `resource-results.json` in the current directory by default. |
| `--impl <name>` | Runs one trial of one implementation in this process and prints its figures as JSON on the last line of standard output. |

`xtask bench-report --resource-json <path>` adds the results to `summary.md` and `results.json`.

**Isolation.** Every trial is a process of its own, so allocator free lists, thread pools and the peak RSS of one trial cannot affect another. The implementations take turns, so a change in the machine's load does not fall on one of them alone.

**The Criterion benchmark has no custom allocator.** Counting adds atomic operations on shared cache lines to every allocation, which would slow down the implementations that allocate most. The counting `#[global_allocator]` is therefore installed only in the `resource_compare` executable. Even there, each trial first measures memory, then turns the counters off, starts the implementation again and measures CPU time.

**Failures.** A trial is KO when a send fails, a message count or checksum is wrong, a reply takes longer than 30 s, an actor or the system does not stop, any thread panics, or the trial takes longer than 90 s. Every metric of that trial then counts as KO, the reason is written to `failures`, and `resource_compare` exits 1 after the other trials.

| Metric | Definition |
| --- | --- |
| `bytes_per_actor`, `allocs_per_actor` | Heap bytes and allocations held by `N` idle actors that have each answered one message, divided by `N`. They include the benchmark's own actor state and send handle, which are the same for all. |
| `<workload>_allocs_per_msg`, `<workload>_bytes_per_msg` | Allocations and allocated bytes per message after the warm-up, whether freed or not, for `ping_pong` and `tell_throughput`. A reallocation counts as one allocation of the new size. |
| `peak_bytes` | Largest live heap of the memory measurement. It depends on how far the sender gets ahead of the receiver. |
| `post_stop_live_bytes` | Heap still allocated after the system, its threads and the Tokio runtime have stopped. A constant remainder is lazily created static data; one that grows with the actors or the messages is a leak. |
| `max_rss_kib` | `ru_maxrss` of the process at the end of the memory measurement, in KiB on Linux and macOS. |
| `idle_cpu_pct` | CPU time divided by wall time while all actors are idle. Shows busy-waiting and needless wake-ups. |
| `<workload>_cpu_pct` | `(user + sys) / wall * 100` for `ping_pong`, `tell_throughput` and `mpsc_contention`; 100% is one core. |
| `<workload>_cpu_ms_per_1m_msg` | CPU milliseconds per million messages. |
| `<workload>_sys_ratio_pct` | `sys / (user + sys) * 100`. Shows time spent in the kernel, such as waiting for and waking threads. |

The idle CPU of `fraktor_*` (0.12% at p50 and up to 0.22% at p95 in [this Linux run](https://github.com/fraktor-io/fraktor-rs/actions/runs/52061670993)) comes from the default 10 ms scheduler tick of Apache Pekko v2.0.0 (`LightArrayRevolverScheduler.scala:331-338`, `tick-duration = 10ms` at `reference.conf:948`): the single scheduler thread wakes 100 times per second, as the one of `pekko-actor` 2.0.0 does, and no worker thread wakes.

A ping-pong round trip is 2 messages. CPU time comes from `getrusage(RUSAGE_SELF)` and covers every thread of the process, the senders included. The Req/s of the allocation metrics is the rate of the same workload in the CPU measurement. Every trial also contains an idle Tokio runtime with 1 worker, as the benchmark does. Linux may split CPU time into `user` and `sys` by sampling clock ticks, so there the kernel share of one short trial is coarse. The program supports 64-bit Linux and macOS.

## Measured Scenarios

| Scenario | Batch Workload and Completion Condition |
| --- | --- |
| `ping_pong` | 1,000 round-trips through two actors' mailboxes with at most one round-trip in flight at a time; verifies both receive counts and checksums. |
| `tell_throughput` | 10,000 messages from the benchmark thread to one actor; waits until the receiver processes all 10,000 and signals completion. |
| `mpsc_contention` | 4 parked OS threads released at a barrier, sending 2,500 messages each to one actor; waits until all sends and receives finish. |
| `spawn_lifecycle` | Spawns 1,000 actors, sends 1 message to each, verifies actor IDs and replies, and waits for all actors to stop and drop their state. |

All cases pass payloads and completion results through `criterion::black_box`. Send API errors, a 30-second response timeout, or count/value mismatches fail the run. Both throughput scenarios verify receive counts and checksums. Because Xtra 0.6.0 may reorder equal-priority messages, its receiver signals completion only after counting all messages.

Actor system and worker-pool startup/shutdown, actor creation/teardown for the first three scenarios, and MPSC sender thread creation sit outside the timed region. `spawn_lifecycle` measures through actor state drop, excluding full system shutdown.

## Thread-Count Scaling Comparison

Setting `ACTOR_COMPARE_THREADS` to a comma-separated list of thread counts runs the scenarios below as `<scenario>/<impl>/<threads>` after the 32 default cases (skipped when unset). `ACTOR_COMPARE_REVERSE=1` reverses both implementation order and thread-count order.

```sh
ACTOR_COMPARE_THREADS=1,2,4,8 scripts/bench_actor_compare.sh --locked -- '_threads/'
```

| Scenario | Batch Workload and Completion Condition |
| --- | --- |
| `ping_pong_threads`, `mpsc_contention_threads` | Same as `ping_pong` and `mpsc_contention`. At most two actors can run at once. |
| `ping_pong_64_pairs_threads` | 64 pairs of actors run 300 round-trips each at the same time; verifies both receive counts and checksums of every pair. |
| `burst_<A>_actors_<T>us_threads` | The benchmark thread gives each of `A` idle actors `T` µs of busy work and waits for one reply from each. The pairs are 8, 16 and 64 actors with 20 µs, 8 and 16 with 100 µs, and 64 with no work. It shows how fast an executor wakes its threads. |

One scenario can be chosen, for example the bursts of 8 actors on 8 threads:

```sh
ACTOR_COMPARE_THREADS=8 scripts/bench_actor_compare.sh --locked -- '^burst_8_actors_'
```

"Same thread count" means the number of threads executing actors, mapped per implementation as follows (at `N = 1`, each configuration matches the default case):

| Implementation | Configuration for `N` Threads | Rationale |
| --- | --- | --- |
| `fraktor_classic_std`, `fraktor_typed_std` | Default dispatcher `ForkJoinExecutorFactory::new(N)` | Directly sets the number of threads of the executor the std default dispatcher uses. |
| `fraktor_classic_thread_pool` | Default dispatcher `ThreadPoolExecutorFactory::new(N)` | The single-queue pool that ran the default dispatcher before [#118](https://github.com/fraktor-io/fraktor-rs/issues/118), for a comparison in one run. |
| `fraktor_classic_tokio` | `TokioSpawner` connected to an `N`-worker Tokio runtime | Runs the same `fraktor` kernel on Tokio's scheduler; `spawn` from a worker thread uses that worker's LIFO slot. |
| `actix` | `N` Arbiters (first is the system arbiter), assigning actors round-robin in creation order | An Arbiter is a single-threaded event loop and actors stay pinned to their Arbiter. For `N >= 2`, the two `ping_pong` actors run on separate threads; `mpsc_contention` has one receiver and stays on one thread. |
| `ractor` | `N`-worker Tokio runtime | Ractor actors are Tokio tasks scheduled on runtime workers. |

Kameo, Xtra, and `fraktor_typed_tokio` are not included in the scaling scenarios.

## Execution Conditions and Dependency Versions

Built with Cargo's `bench` profile (optimized with line-table debug info for stack sampling). Each implementation uses 1 actor-processing worker; MPSC adds 4 sender threads.

| Implementation | Version | Worker and Mailbox |
| --- | --- | --- |
| fraktor classic / typed std | `0.0.0`, commit `874f3feeb` | `ThreadPoolExecutorFactory`, default unbounded mailbox, max 5 messages per turn. |
| fraktor classic / typed Tokio | Same | `TokioSpawner` wired into the default dispatcher executor, same mailbox and turn limit. Both use `std` `ChannelBoundary` at the system boundary. |
| Actix | `0.13.6` | 1 Arbiter, `try_send`, bounded mailbox. |
| Ractor | `0.16.6` | 1 Tokio worker, `cast`, unbounded. |
| Kameo | `0.22.2` | 1 Tokio worker, `tell().try_send()`, unbounded. |
| Xtra | `0.6.0` | 1 Tokio worker, unbounded priority queue polling `send().detach()` until accepted. |

Actix mailbox capacities are 16,384 for throughput cases and 16 for ping-pong and spawn-lifecycle—all above the maximum in-flight count. `fraktor` processes mailboxes on its default dispatcher, Actix spawns actors directly on its Arbiter, and `fraktor` requests spawning through its guardian. Scheduler, management message, and actor-registration costs are included in the measurements.

Criterion is `0.5.1` and Tokio is `1.54.1`. Exact dependency versions are pinned in [Cargo.lock](Cargo.lock).

## Initial Baseline Medians and Ranges

Values in parentheses show min–max medians across 5 runs. Criterion computes the median of 15 samples per run (elapsed time divided by batch iterations). Ping-pong and spawn-lifecycle divide by batch size; throughput computes messages/sec from the 10,000-message batch time.

| Implementation | Ping-Pong (µs/rt) | Single Sender (M msg/s) | 4 Senders (M msg/s) | Spawn/Stop (µs/actor) |
| --- | ---: | ---: | ---: | ---: |
| `fraktor_classic_std` | 1.550 (1.521–1.613) | 2.035 (1.842–2.152) | 1.365 (1.262–1.460) | 9.583 (9.425–10.172) |
| `fraktor_typed_std` | 1.748 (1.645–1.777) | 1.792 (1.734–1.910) | 1.323 (1.209–1.416) | 11.254 (11.120–12.010) |
| `fraktor_classic_tokio` | 1.660 (1.608–1.993) | 1.971 (1.855–2.079) | 1.321 (1.218–1.437) | 10.244 (9.870–11.619) |
| `fraktor_typed_tokio` | 1.960 (1.877–2.056) | 1.748 (1.547–1.932) | 1.320 (1.230–1.413) | 12.401 (11.579–13.342) |
| `actix` | 0.169 (0.162–0.276) | 4.783 (4.484–6.313) | 3.514 (3.317–3.813) | 0.711 (0.646–0.802) |
| `ractor` | 0.285 (0.284–0.348) | 6.501 (5.155–6.637) | 3.807 (3.392–4.010) | 1.666 (1.538–2.518) |
| `kameo` | 0.373 (0.358–0.423) | 4.739 (4.375–5.326) | 3.462 (3.190–3.886) | 1.854 (1.678–2.805) |
| `xtra` | 0.313 (0.308–0.371) | 3.700 (3.290–4.515) | 3.728 (3.530–3.894) | 1.092 (0.895–1.646) |

Measured on 2026-12-10 17:30–17:37 JST on an Apple M4 Pro (`Mac16,11`, `arm64`, `nproc = 14`: 10 performance cores + 4 efficiency cores, 64 GiB RAM, macOS 27.2.1) with `rustc 1.100.0 (0ef1bc386 2026-11-09)` on `aarch64-apple-darwin`.

`uptime` load averages were `13.80, 14.85, 17.59` at start and `14.66, 14.89, 16.57` at end (1-minute average 12.51–18.02). Because the machine was shared, `heavy-queue run --exclusive -- cargo bench --manifest-path benchmarks/actor-compare/Cargo.toml` was executed 5 times with implementation order reversed on even runs (500 ms warmup, 1 s target measurement time, 15 samples per case).

## Profiling on Linux

[`.github/workflows/profile-actor-compare.yml`](../../.github/workflows/profile-actor-compare.yml) profiles `fraktor_classic_std` in the single-sender (`tell_throughput`) and `ping_pong` scenarios on `ubuntu-latest`. It is started by hand (`workflow_dispatch`) and runs the same script that works on any Linux machine with `perf` and `jq`:

```sh
sudo sysctl -w kernel.perf_event_paranoid=-1 kernel.kptr_restrict=0
sudo mount -o "remount,mode=0750,gid=$(id -g)" /sys/kernel/tracing
scripts/profile_actor_compare.sh both 15 /tmp/actor-compare-profile
```

The script runs the unchanged benchmark code, built with frame pointers, so its time per operation can differ slightly from the daily table. It reports the CPU time, the context switches and the counters of `perf stat` per operation, the functions that use CPU time (`cpu-clock` samples), and the functions in which threads block (every context switch). The output directory also holds the folded stacks (`cpu.folded`, `blocked-count.folded`, `blocked-ns.folded`, `tracepoints.folded`), which flame graph tools read. A `cpu-clock` sample that falls due while the kernel has interrupts off is counted where they are turned on again, so read kernel functions as approximate.

Two parts of the report depend on the machine. Neither fails the run when it is missing:

| Part | Needs | Without it |
| --- | --- | --- |
| `cycles`, `instructions`, `cache-misses`, `LLC-load-misses` and `branch-misses` per operation ([how to read them](#hardware-counters-perf-stat)) | A hardware counter unit, which virtual machines often lack | The row reads `not supported`. |
| Futex calls and context switches by kind and by function (`syscalls:sys_enter_futex`, `sched:sched_switch`) | Read access to `/sys/kernel/tracing`, which the second command above gives | A sentence replaces the two tables. The blocked-time tables use the `context-switches` software event and stay. |

The futex tables show both sides: `WAIT` calls come from threads that park, `WAKE` calls from threads that wake others. Many more `WAIT` calls than `switched out, asleep` mean that many waits ended before the thread slept.

The workflow then runs [`dhat_compare`](#allocation-call-stacks-dhat_compare) for all 8 implementations in the same scenarios and adds the top allocation sites to the run page. The `actor-compare-profile-results` artifact holds the output directory of the script and, in `dhat/`, the `dhat-heap-*.json` files, `summary.md` and `results.json`. It is kept for 30 days. The two parts do not depend on each other: if one fails, the other still reports, and the run fails.

## Limiting Factors Observed in Profiling

One case from each of ping-pong, single-sender, and 4-sender scenarios was profiled separately with `--profile-time 5`, sampling stacks for 3 seconds at 1 ms intervals via macOS `sample`.

| Case | Dominant Work Observed in Stacks |
| --- | --- |
| Ping-pong, `fraktor_classic_std` | Both actors execute sequentially on 1 worker. `MailboxRun::run` appeared in 693 of 1,731 stacks, spending time in `SharedTables::invoke`, rescheduling the next turn, and locking. |
| Single sender, `fraktor_typed_tokio` | Sender enqueues concurrently with worker `MailboxRun::run`. `SpinRawLock::lock` and `try_lock` dominated the top frames. The 1.748M msg/s median corresponds to ~5.72 ms per 10,000 messages. |
| 4 senders, `xtra` | `__psynch_mutexwait` appeared in sender stacks; multiple senders and the receiver contended on the same queue lock, keeping 4-sender throughput near the single-sender median. |

`fraktor` `std` and Tokio ranges overlapped in single-sender and 4-sender throughput. These numbers reflect short local messages under the worker and queue configurations listed above; other concurrency levels and application workloads have not yet been measured.

## Local Bottleneck Profiling (`dhat`, `samply`, `perf stat`)

The tables above show how fast an implementation is and how much it allocates. These tools show where the time and the allocations come from. Run every command from the repository root.

| Question | Tool | Platform |
| --- | --- | --- |
| Which call stacks allocate, and which leave memory behind? | `dhat_compare` and `xtask dhat-report` | Linux, macOS |
| Which functions use the CPU time? | `samply` | Linux, macOS |
| Do cache misses, branch misses or context switches limit the run? | `perf stat` | Linux |

### Allocation call stacks (`dhat_compare`)

```sh
cargo run --profile bench --locked --manifest-path benchmarks/actor-compare/Cargo.toml --features dhat-heap --bin dhat_compare -- --output-dir benchmarks/actor-compare/target/dhat
cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- dhat-report benchmarks/actor-compare/target/dhat-report benchmarks/actor-compare/target/dhat
```

The first command writes one `dhat-heap-<impl>-<scenario>.json` per implementation and scenario. The second prints the call stacks that allocated the most bytes and those that left the most bytes behind, and writes them to `summary.md` and `results.json` in its first directory. To browse a whole profile, open its JSON file in [dhat's viewer](https://nnethercote.github.io/dh_view/dh_view.html).

| Option of `dhat_compare` | Effect |
| --- | --- |
| `--impl <name>` | Profiles one of the 8 implementations; `all` by default. |
| `--scenario <name>` | `ping_pong`, `single_sender` (`tell_throughput`), `four_senders` (`mpsc_contention`) or `all`, the default. |
| `--smoke` | Runs 1 batch instead of 10. It shows that the profiling works. |
| `--output-dir <dir>` | Where to write the profiles; `dhat-results` in the current directory by default. |

- `--profile bench` optimizes like `--release` and adds line numbers. With `--release` the call stacks have function names only, and inlined functions are missing.
- Every profile comes from a process of its own and covers the start of the implementation, all batches, and the complete stop. The bytes at the end are therefore what the stopped implementation left behind. Lazily created static data is part of them.
- A run fails on the conditions of `resource_compare`, with a limit of 300 s per profile: a wrong message count or checksum, a late reply, or a panic in any thread. A failed run leaves no `.json` file.
- dhat walks the stack on every allocation, which makes the run many times slower. Use its counts and sizes, never its times. How far the senders get ahead of the receiver changes as well, and with it the bytes at the peak.
- dhat is an optional dependency behind the `dhat-heap` feature, and only `dhat_compare` installs its allocator. The Criterion benchmark and `resource_compare` do not link it.

### On-CPU flame graphs (`samply`)

`samply` (`cargo install --locked samply`) samples the stacks of all threads and opens them in the Firefox Profiler. Profile the benchmark executable itself, not `cargo`:

```sh
cargo bench --manifest-path benchmarks/actor-compare/Cargo.toml --locked --no-run
samply record <path> --bench --profile-time 5 '^ping_pong/fraktor_classic_std$'
```

The first command prints the path of the executable; put it in place of `<path>`. `--profile-time 5` repeats the case for 5 seconds without Criterion's analysis. On Linux, `samply` needs `kernel.perf_event_paranoid` to be 1 or lower.

### Hardware counters (`perf stat`)

```sh
perf stat -e cycles,instructions,cache-misses,branch-misses,context-switches,cpu-migrations -- <path> --bench --profile-time 5 '^mpsc_contention/fraktor_classic_std$'
```

| Counter | What a high value suggests |
| --- | --- |
| `instructions` / `cycles` | Below about 1, the cores wait, often for memory. High values mean that the work itself is the cost. |
| `cache-misses` | Data that moves between cores (contended locks, false sharing) or does not fit into the cache. |
| `branch-misses` | Unpredictable branches. |
| `context-switches` | Threads that park and wake often. |
| `cpu-migrations` | Threads that the kernel moves between cores, which costs them their warm caches. |

Compare the counters of two implementations or two commits for the same case, and divide them by the work done: a faster run completes more batches in the same 5 seconds. Many virtual machines, hosted CI runners included, do not provide the hardware counters and show `<not supported>`. macOS has no `perf`.
