# Rust Stream Comparison Benchmarks

English | [日本語](README.ja.md)

Compares `fraktor-stream` (on `std` and Tokio workers) with two baselines: `futures` / `tokio-stream` combinators and `actix::StreamHandler`. `benchmarks/stream-compare` maintains its own Cargo workspace and `Cargo.lock`. It is the stream counterpart of [`benchmarks/actor-compare`](../actor-compare/README.md).

No baseline figures are published here yet. A [scheduled workflow](#scheduled-workflow) measures the suite for reference.

## Implementations

| Implementation | What runs the stream |
| --- | --- |
| `fraktor_stream_std` | `fraktor-stream-kernel`, materialized by `SystemMaterializer` on a default dispatcher with `ForkJoinExecutorFactory::new(1)`. |
| `fraktor_stream_tokio` | The same graphs with `TokioDispatcherExecutorFactory` as the executor of the default dispatcher, on a Tokio runtime with 1 worker. |
| `tokio_stream_futures` | `futures-util` combinators, `tokio_stream::wrappers::ReceiverStream` and bounded `tokio::sync::mpsc` channels, folded in a task on a Tokio runtime with 1 worker. |
| `actix_stream_handler` | The same streams, folded by an actor through `actix::StreamHandler` on 1 Arbiter. The tasks that feed it run on the same Arbiter. |

Each implementation processes streams on one worker thread. The thread that starts a stream and waits for its result comes on top.

The two baselines share the code of their pipelines, so they differ only in the consumer: a task or an actor.

### Frameworks that are not compared

- `rxrust` is a push-based ReactiveX implementation without `request(n)` pull backpressure. A comparison of bounded backpressure or asynchronous boundaries with it would measure different things.
- `riker` is unmaintained. `ractor`, `kameo` and `xtra` have no stream graph and no backpressure engine. `ractor`, `kameo` and `xtra` are compared as actors in [`actor-compare`](../actor-compare/README.md).

## Measured Scenarios

Every run takes 10,000 elements (`0..10_000`) from a source. The implementations call the same functions for mapping, filtering and folding.

| Scenario | Workload | Check |
| --- | --- | --- |
| `linear_pipeline` | Source, map (`x * 3`), filter (even values) and fold, without an asynchronous boundary. | 5,000 elements arrive; checksum depends on the order. |
| `bounded_backpressure` | A fast source, a buffer of 64 elements, and a slow consumer behind an asynchronous boundary. | 10,000 elements arrive; checksum depends on the order. |
| `map_async` | Up to 8 futures in flight, with results in the order of the elements. | 10,000 elements arrive; checksum depends on the order. |
| `map_async_unordered` | The same with results in the order of completion. | 10,000 elements arrive; checksum does not depend on the order. |
| `batch` | A fast source, aggregates of up to 32 elements while the consumer is busy, then backpressure, and a slow consumer. | All 10,000 elements are in 313 to 9,999 aggregates; checksum over the elements. |
| `conflate` | The same with aggregates without a limit, so the source never waits. | All 10,000 elements are in 1 to 9,999 aggregates; checksum over the elements. |

A lost, repeated or changed element, a 30-second timeout or a panic fails the run. `batch` and `conflate` are the two parts of the "batch / conflate" scenario of the issue; they have a table each, because their figures mean different things.

The slow consumer spends 256 rounds of integer arithmetic on each element or aggregate it receives. The futures of `map_async` suspend once and are woken at once, so the figures show the bookkeeping of the operator and not a timer.

A Criterion iteration contains the materialization of the stream, all 10,000 elements and the completion. The start and the stop of the actor system, the Tokio runtime or the Actix system are outside. `fraktor` builds the graph once and materializes it in every iteration.

## Differences to Know When Reading the Figures

- **The baselines aggregate by hand.** Neither `futures` nor `tokio-stream` has `batch` or `conflate`. A task written for this benchmark does it instead: it sends an aggregate as soon as the consumer has room, and otherwise adds elements to it. `fraktor` uses its own `batch` and `conflate_with_seed` operators.
- **`conflate` is not a cost per element.** The figure is the time of the run divided by 10,000, but the consumer works once per aggregate, and how many aggregates there are depends on scheduling. In a trial run, `actix_stream_handler` made 7 aggregates of the 10,000 elements and the others 127 to 210. An implementation that aggregates more leaves its consumer less to do. In the same trial, `batch` made 313 or 314 aggregates in every implementation.
- **Buffers.** `fraktor` sets the input buffer of an island to 64, the baselines the capacity of a channel. A task that waits in `send` holds one more element, so the source of the baselines got up to 65 elements ahead of the consumer, and the one of `fraktor` 64. The aggregates of `batch` and `conflate` go through a buffer of 1.
- **Boundaries differ in kind.** An asynchronous boundary of `fraktor` separates two actors, the one of the baselines two tasks, or a task and an actor.
- **`filter` of `fraktor`.** The kernel has `filter` on `FlowWithContext`, so `linear_pipeline` carries a context of type `()`, which has no size.

## Running

Run from the repository root, on a machine with no other heavy work running:

```sh
cargo bench --manifest-path benchmarks/stream-compare/Cargo.toml --locked -- --test
cargo bench --manifest-path benchmarks/stream-compare/Cargo.toml --locked
cargo bench --manifest-path benchmarks/stream-compare/Cargo.toml --locked -- '^batch/fraktor_'
cargo deny --config deny.toml --workspace --locked --manifest-path benchmarks/stream-compare/Cargo.toml check licenses bans sources
```

`--test` runs every case once and checks its result. A full run takes about 1 minute. Every case has 15 samples, 500 ms of warm-up and a target of 1 s of measurement. Criterion writes to `benchmarks/stream-compare/target/criterion/`. Prefixing `STREAM_COMPARE_REVERSE=1` reverses the order of the implementations within each scenario.

[`xtask bench-report`](../../tools/xtask/README.md#benchmark-results) turns the results into tables:

```sh
cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- bench-report --suite stream-compare --resource-json resource-results.json success benchmarks/stream-compare/target/criterion benchmarks/stream-compare/target/bench-report
```

It holds the list of implementations and scenarios, so a change to the suite needs the same change there. If a case is missing, malformed or unknown, it writes the reasons instead of the tables and exits 1.

## Scheduled Workflow

[`.github/workflows/bench-stream-compare.yml`](../../.github/workflows/bench-stream-compare.yml) guards this crate against compile and runtime bit-rot and measures it, on a daily UTC schedule and on `workflow_dispatch`. It runs only on GitHub-hosted `ubuntu-latest` runners and does not block pull requests or merge queues. It runs two smoke tests, a dependency check and, if both smoke tests succeeded, the two full measurements:

```sh
cargo bench --manifest-path benchmarks/stream-compare/Cargo.toml --locked -- --test
cargo run --release --locked --manifest-path benchmarks/stream-compare/Cargo.toml --bin resource_compare -- --smoke --output "$RUNNER_TEMP/resource-smoke.json"
cargo deny --config deny.toml --workspace --locked --manifest-path benchmarks/stream-compare/Cargo.toml check licenses bans sources
cargo bench --manifest-path benchmarks/stream-compare/Cargo.toml --locked
cargo run --release --locked --manifest-path benchmarks/stream-compare/Cargo.toml --bin resource_compare -- --output "$RUNNER_TEMP/stream-compare/resource-results.json"
```

Each run shows its results as [statistics tables](#statistics-tables) on the run page and uploads them as the `stream-compare-results` artifact, kept for 90 days: the tables (`summary.md`), the figures (`results.json`), the output of `resource_compare` (`resource-results.json`) and Criterion's JSON files (`criterion/`).

Every failure fails the run. There are no tables and no artifact if a smoke test or the Criterion benchmark fails, a case is missing, malformed or unknown, or the memory and CPU results are missing or incomplete. If only the dependency check or some memory and CPU trials fail, the tables still appear, with the failed trials as KO.

Figures from these shared runners are for reference. Their hardware and load change from run to run, so do not compare them with figures from another machine.

## Statistics Tables

There is one table per metric with one row per implementation, for the Criterion results and for the [memory and CPU results](#memory-usage-and-cpu-load) alike. The columns follow Gatling's STATISTICS table and are the same as in [`actor-compare`](../actor-compare/README.md#statistics-tables):

| Column | Definition |
| --- | --- |
| Total | Samples taken (`N`): Criterion samples, or trials of `resource_compare`. |
| OK, KO, % KO | Samples that succeeded and failed, and `KO / Total * 100`. Only OK samples enter the columns below. |
| Req/s | Source elements per second at the mean time per element. `—` for metrics without a rate. |
| Min, Max | Smallest and largest sample. |
| p50, p75, p90, p95, p99 | Percentiles by **linear interpolation between the closest ranks**: the value at rank `(N - 1) * p / 100` of the sorted samples, counted from 0. p50 is the median. |
| Mean | Arithmetic mean. |
| Std Dev | **Sample** standard deviation (divisor `N - 1`), not the population's (divisor `N`). `—` for a single sample. |

- The Criterion tables show nanoseconds per source element (`ns/elem`): the time of a run divided by 10,000. Lower is better, and p90 to Max are the slow tail.
- A Criterion sample is the mean of many runs, so the percentiles describe the spread of samples, not the latency of single elements.
- With `N` samples, percentiles above `100 * (N - 2) / (N - 1)` lie between the two largest samples: p95 and p99 for Criterion's 15 samples, p99 for 25 trials.
- A Criterion case stops at the first failure, so its rows always have `KO = 0`; a failed run has no tables.

## Memory Usage and CPU Load

`resource_compare` measures the memory and the CPU time of the same implementations and scenarios. Run it on an otherwise idle machine, from the repository root:

```sh
cargo run --release --locked --manifest-path benchmarks/stream-compare/Cargo.toml --bin resource_compare -- --output resource-results.json
cargo run --release --locked --manifest-path benchmarks/stream-compare/Cargo.toml --bin resource_compare -- --smoke --output resource-results.json
cargo run --release --locked --manifest-path benchmarks/stream-compare/Cargo.toml --bin resource_compare -- --impl fraktor_stream_std
```

| Option | Effect |
| --- | --- |
| none | 25 trials per implementation, each with 1,000 idle streams and 200 ms idle; should take about 2 minutes, estimated from single trials. Prints every table and writes the JSON. |
| `--smoke` | 5 trials with 16 streams, 50 ms idle and 1 batch per workload; takes seconds. It shows that the measurement works; its figures mean nothing. |
| `--output <path>` | Where to write the JSON; `resource-results.json` in the current directory by default. |
| `--impl <name>` | Runs one trial of one implementation in this process and prints its figures as JSON on the last line of standard output. |

**Isolation.** Every trial is a process of its own, so allocator free lists, thread pools and the peak RSS of one trial cannot affect another. The implementations take turns.

**The Criterion benchmark has no custom allocator.** The counting `#[global_allocator]` is installed only in the `resource_compare` executable. Even there, each trial first measures memory, then turns the counters off, starts the implementation again and measures CPU time. The allocator and the CPU reader are the source files of `actor-compare`.

**Failures.** A trial is KO when a check of a scenario fails, a result takes longer than 30 s, any thread panics, or the trial takes longer than 90 s. Every metric of that trial then counts as KO, the reason is written to `failures`, and `resource_compare` exits 1 after the other trials.

| Metric | Definition |
| --- | --- |
| `bytes_per_stream`, `allocs_per_stream` | Heap bytes and allocations held by `N` idle streams that have each passed one element, divided by `N`. Such a stream is a queue of 64 elements, a stage that observes the element, and a fold. |
| `<workload>_allocs_per_elem`, `<workload>_bytes_per_elem` | Allocations and allocated bytes per source element after the warm-up, whether freed or not. They contain the materialization of the stream, spread over its 10,000 elements. A reallocation counts as one allocation of the new size. |
| `peak_bytes` | Largest live heap of the memory measurement. |
| `post_completion_live_bytes` | Heap still allocated after all streams have completed and the system, its threads and the Tokio runtime have stopped. A constant remainder is lazily created static data; one that grows with the streams or the elements is a leak. |
| `max_rss_kib` | `ru_maxrss` of the process at the end of the memory measurement, in KiB on Linux and macOS. |
| `idle_cpu_pct` | CPU time divided by wall time while all streams are materialized and idle. |
| `<workload>_cpu_pct` | `(user + sys) / wall * 100`; 100% is one core. |
| `<workload>_cpu_ms_per_1m_elem` | CPU milliseconds per million source elements. |
| `<workload>_sys_ratio_pct` | `sys / (user + sys) * 100`. |

`<workload>` is each of the six scenarios above. CPU time comes from `getrusage(RUSAGE_SELF)` and covers every thread of the process. Every trial also contains an idle Tokio runtime with 1 worker, as the benchmark does. The program supports 64-bit Linux and macOS.

## Dependency Versions

Criterion `0.5.1`, Tokio `1.54.1`, `tokio-stream` `0.1.19`, `futures-util` `0.3.34` and Actix `0.13.6`. Exact versions are pinned in [Cargo.lock](Cargo.lock).
