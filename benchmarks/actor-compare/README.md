# Rust Actor Runtime Comparison Benchmarks

English | [日本語](README.ja.md)

Compares `fraktor-rs` (classic and typed, on `std` and Tokio workers) against four external Rust actor implementations (Actix, Ractor, Kameo, and Xtra). `benchmarks/actor-compare` maintains its own Cargo workspace and `Cargo.lock`.

Unmaintained crates (Bastion, Riker, and Axiom) were removed because their dependencies carry unpatched vulnerabilities (#2416).

In the initial baseline run (43 default cases at the time, including Bastion, Riker, and Axiom, measured 5 times each), there were 0 received-count mismatches, 0 send failures, and 0 timeouts. Across the four `fraktor` configurations, median round-trip latency was 1.550–1.960 µs and single-sender throughput was 1.748–2.035M msg/s. The current default suite covers 32 cases (8 implementations × 4 scenarios).

## Benchmark policy and CI

This repository separates benchmarks into two tiers.

- Per-PR deterministic single-threaded regression tracking lives in [`benchmarks/codspeed`](../codspeed/README.md), where [`.github/workflows/codspeed.yml`](../../.github/workflows/codspeed.yml) runs `fraktor-rs` hot paths in CodSpeed `simulation` mode.
- Multithreaded cross-runtime wall-clock comparisons live in `benchmarks/actor-compare`.

[`.github/workflows/bench-actor-compare.yml`](../../.github/workflows/bench-actor-compare.yml) guards `benchmarks/actor-compare` against compile and runtime bit-rot and measures it, on a daily UTC schedule and on `workflow_dispatch`. The workflow runs only on GitHub-hosted `ubuntu-latest` runners and does not block pull requests or merge queues. It runs two checks and then the full suite:

```sh
cargo bench --manifest-path benchmarks/actor-compare/Cargo.toml --locked -- --test
cargo deny --config deny.toml --workspace --locked --manifest-path benchmarks/actor-compare/Cargo.toml check licenses bans sources
cargo bench --manifest-path benchmarks/actor-compare/Cargo.toml --locked
```

Each run shows its results as a table on the run page and uploads them as the `actor-compare-results` artifact, kept for 90 days: the table (`summary.md`), the figures (`results.json`) and Criterion's JSON files (`criterion/`). Criterion's HTML report is not produced, because this crate builds Criterion without `html_reports`. If the benchmark fails or a case is missing, malformed or unknown, the run fails and shows no table. [`xtask bench-report`](../../tools/xtask/README.md#benchmark-results) builds the table and holds its list of implementations and scenarios, so a change to the suite needs the same change there.

Figures from these shared runners are for reference. Their hardware and load change from run to run, so do not compare them with the [table below](#initial-baseline-medians-and-ranges), which was measured by hand on an Apple M4 Pro.

## Running

Run from the repository root, on a machine with no other heavy work running:

```sh
scripts/bench_actor_compare.sh --locked -- --test
scripts/bench_actor_compare.sh --locked
scripts/bench_actor_compare.sh --locked -- '^ping_pong/fraktor_'
```

`--test` executes one batch per case and verifies message delivery and shutdown. Criterion output is written to `benchmarks/actor-compare/target/criterion/`. Prefixing `ACTOR_COMPARE_REVERSE=1` reverses the execution order of implementations within each scenario.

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

## Limiting Factors Observed in Profiling

One case from each of ping-pong, single-sender, and 4-sender scenarios was profiled separately with `--profile-time 5`, sampling stacks for 3 seconds at 1 ms intervals via macOS `sample`.

| Case | Dominant Work Observed in Stacks |
| --- | --- |
| Ping-pong, `fraktor_classic_std` | Both actors execute sequentially on 1 worker. `MailboxRun::run` appeared in 693 of 1,731 stacks, spending time in `SharedTables::invoke`, rescheduling the next turn, and locking. |
| Single sender, `fraktor_typed_tokio` | Sender enqueues concurrently with worker `MailboxRun::run`. `SpinRawLock::lock` and `try_lock` dominated the top frames. The 1.748M msg/s median corresponds to ~5.72 ms per 10,000 messages. |
| 4 senders, `xtra` | `__psynch_mutexwait` appeared in sender stacks; multiple senders and the receiver contended on the same queue lock, keeping 4-sender throughput near the single-sender median. |

`fraktor` `std` and Tokio ranges overlapped in single-sender and 4-sender throughput. These numbers reflect short local messages under the worker and queue configurations listed above; other concurrency levels and application workloads have not yet been measured.
