# fraktor-rs and Apache Pekko on the JVM

English | [日本語](README.ja.md)

Compares `fraktor-rs` with Apache Pekko v2.0.0 on the JVM (#4187). One driver runs both, alternately and on the same machine. It covers the four default scenarios of `benchmarks/actor-compare`, for the classic and for the typed actors, and the six scenarios of `benchmarks/stream-compare`.

[`benchmarks/actor-compare`](../actor-compare/README.md) and [`benchmarks/stream-compare`](../stream-compare/README.md) compare Rust implementations. Do not put their figures next to these: they come from other runs, and there the warm-up is too short for a JVM.

## Running

You need a JDK 25 (Eclipse Temurin is the reference), `sbt`, and the Rust toolchain of this repository. Run from the repository root, on a machine with no other heavy work running:

```sh
export JAVA_HOME=/path/to/jdk-25
benchmarks/pekko-compare/run.sh --smoke /tmp/pekko-compare-smoke
benchmarks/pekko-compare/run.sh /tmp/pekko-compare
benchmarks/pekko-compare/run.sh --suite typed /tmp/pekko-compare-typed
benchmarks/pekko-compare/run.sh --suite stream /tmp/pekko-compare-stream
```

`--suite` chooses what is compared. Without it, the classic actors are measured.

| `--suite` | Implementations |
| --- | --- |
| `classic` | `fraktor_classic_std` and `pekko_classic_jvm` |
| `typed` | `fraktor_typed_std` and `pekko_typed_jvm` |
| `stream` | `fraktor_stream_std` and `pekko_stream_jvm` |
| `all` | all six, in one run |

`--smoke` takes seconds after the build. It shows that both sides work; its figures mean nothing. The full run takes about 10 minutes for `classic` and for `typed`, and about 15 minutes for `stream`, which is estimated from single trials. `run.sh` exits 1 when a trial fails, after it has run the other trials and written the files.

To measure one scenario of the JVM side only, run this in `benchmarks/pekko-compare`. The argument is `ping_pong`, `tell_throughput`, `mpsc_contention`, `spawn_lifecycle` or `resources`, with `--smoke` before it for a quick check and `--suite typed` before it for the typed actors. With `--suite stream` it is one of the [stream scenarios](#streams) or `resources`. The trial prints its figures as JSON on the last line of standard output:

```sh
sbt --server --java-home "$JAVA_HOME" writeRuntimeClasspath
"$JAVA_HOME/bin/java" --enable-native-access=ALL-UNNAMED -XX:+UseG1GC -Xms2g -Xmx2g \
  -cp "$(cat target/runtime.classpath)" fraktor.bench.pekko.Main ping_pong
```

Run the tests of the JVM side and of the driver with:

```sh
(cd benchmarks/pekko-compare && sbt --server --java-home "$JAVA_HOME" testFull)
cargo test --release --locked --manifest-path benchmarks/pekko-compare/driver/Cargo.toml
```

`sbt test` skips suites whose result sbt has cached; `testFull` runs all of them.

## What Is Measured

### Actors

Both sides do the work that [`benchmarks/actor-compare`](../actor-compare/README.md#measured-scenarios) describes. The driver compiles the Rust scenarios of that benchmark, and [`Scenarios.scala`](src/main/scala/fraktor/bench/pekko/Scenarios.scala) repeats them with the same message counts, senders and checks.

| Scenario | One batch | Unit |
| --- | --- | --- |
| `ping_pong` | 1,000 round trips between two actors, one in flight | `us/round-trip` |
| `tell_throughput` | 10,000 messages from one thread to one actor | `M msg/s` |
| `mpsc_contention` | 2,500 messages from each of 4 threads to one actor | `M msg/s` |
| `spawn_lifecycle` | 1,000 actors are created, answer one message each, and stop | `us/actor` |

| Setting | `fraktor_classic_std` | `pekko_classic_jvm` |
| --- | --- | --- |
| Actor threads | `ForkJoinExecutorFactory::new(1)` | `fork-join-executor` with `parallelism-min = parallelism-max = 1` |
| Messages per turn | `Throughput::new(5)` | `throughput = 5` |
| Mailbox | default, unbounded | default, unbounded |
| Sender | `no_sender()` | `ActorRef.noSender` |
| Supervision of the actors | stopping strategy | stopping strategy |

The typed actors have the same number of threads and messages per turn. They differ in what the typed APIs do by default:

| Setting | `fraktor_typed_std` | `pekko_typed_jvm` |
| --- | --- | --- |
| Actors | `Behaviors::receive_message` | `Behaviors.receiveMessage` |
| Creation | `spawn_anonymous` by the guardian of the system | `spawnAnonymous` by the guardian of the system |
| Mailbox | default, unbounded | default, `SingleConsumerOnlyUnboundedMailbox` |
| Sender | none, `tell` takes only the message | none, `tell` takes only the message |
| Supervision of the actors | default, an actor that fails stops | default, an actor that fails stops |

Every send creates a new immutable message on both sides.

### Streams

Both sides do the work that [`benchmarks/stream-compare`](../stream-compare/README.md#measured-scenarios) describes. The driver compiles the Rust graphs and checks of that benchmark, and [`StreamProtocol.scala`](src/main/scala/fraktor/bench/pekko/StreamProtocol.scala) and [`StreamBackend.scala`](src/main/scala/fraktor/bench/pekko/StreamBackend.scala) repeat them. One batch materializes a stream, sends 10,000 elements through it and waits for its completion. The unit is `ns/elem`, the time of the batch divided by 10,000.

| Scenario | Graph | Check |
| --- | --- | --- |
| `linear_pipeline` | source, `map` (`x * 3`), `filter` (even values), fold, without an asynchronous boundary | 5,000 elements, checksum depends on the order |
| `bounded_backpressure` | fast source, asynchronous boundary with a buffer of 64, slow consumer | 10,000 elements, checksum depends on the order |
| `map_async` | 8 futures in flight, results in the order of the elements | 10,000 elements, checksum depends on the order |
| `map_async_unordered` | 8 futures in flight, results in the order of completion | 10,000 elements, checksum does not depend on the order |
| `batch` | fast source, aggregates of up to 32 elements, slow consumer behind a buffer of 1 | all 10,000 elements in 313 to 9,999 aggregates, checksum |
| `conflate` | the same with aggregates without a limit | all 10,000 elements in 1 to 9,999 aggregates, checksum |

The slow consumer spends 256 rounds of integer arithmetic on each element or aggregate.

| Setting | `fraktor_stream_std` | `pekko_stream_jvm` |
| --- | --- | --- |
| Threads and messages per turn | as for the actors: 1 and 5 | as for the actors: 1 and 5 |
| Materializer | `SystemMaterializer` | `SystemMaterializer` |
| Buffer of an asynchronous boundary | `Attributes::input_buffer(64, 64)`, and `(1, 1)` before the consumer of aggregates | `Attributes.inputBuffer(64, 64)`, and `(1, 1)` before the consumer of aggregates |
| `map_async` | the future suspends once and is woken at once | the future runs as a task of its own on the dispatcher |
| `resources` | each of the six scenarios, then 1,000 idle streams | each of the six scenarios, then 1,000 idle streams |

Note these points when you read the figures:

- **Futures are never complete when the operator gets them.** Pekko passes the result of a completed future on at once, without its bookkeeping, so `Future.successful` would measure a shortcut. Here the future runs on the one dispatcher thread, which is still busy with the operator. A test counts completed futures and expects none.
- **Buffers.** A test measures that the source gets exactly 64 elements ahead of the consumer. Pekko's default buffer is 16.
- **`conflate` and `batch` depend on scheduling.** The consumer works once per aggregate, so an implementation that aggregates more leaves its consumer less to do. The harness checks the number of aggregates, but does not report it.
- **Values.** The elements of Pekko's operators are objects, and its fold creates a new tally for each element. `fraktor-rs` holds elements and tally in place. Both are what the APIs offer.
- **`filter` of `fraktor-rs`** belongs to `FlowWithContext`, so its `linear_pipeline` carries a context without a size.

### Both

All modules of Pekko share the class path of the JVM side. The `reference.conf` of `pekko-stream` adds the system materializer to every actor system, and that of `pekko-actor-typed` adds the typed extensions and the SLF4J logger. `Backend.config` in [`Protocol.scala`](src/main/scala/fraktor/bench/pekko/Protocol.scala) therefore loads only what the measured API needs. Only the serializers of the other modules remain registered.

**Work is checked, not assumed.** Each actor counts its messages and adds up their values, and every batch compares both with the expected result. A trial fails when a message is lost, a value is wrong, a reply takes longer than 30 s, or Pekko reports a dead letter, which includes the messages left in the mailboxes at the end. The sums also keep the compilers from removing the work. The tests run the scenarios with actors that drop a message, that count without reading, and that never answer, and expect the matching error. A stream reports the number of its elements and a checksum when it completes, and every batch checks both. The tests run the streams with an element missing, with two elements swapped and without aggregation, and expect the matching error.

**Warm-up.** Every trial runs 1,000 batches before its first sample. The JVM then goes on until it is steady, which takes at least 10 s:

- the throughput of the latest five windows of 1 s differs by at most 5% of their median;
- the JIT compiler was busy for at most 1% of that time;
- the heap in use after a garbage collection did not grow by more than 5% in them. Without two collections in these windows there is nothing to compare, and the rule does not apply.

A JVM that is not steady after 120 s fails the trial. It is never measured cold.

**Stalls.** A trial has no fixed time limit as long as it makes progress. When no batch and no other step ends for 90 s, the process reports the stall and exits 1.

**Order.** Every trial is a process of its own and runs one scenario. The two implementations of a suite take turns, and the order is reversed from round to round. A full run has 3 rounds with 15 samples of 500 batches per scenario.

**JVM options.** Scenarios run with G1 and a heap of 2 GiB (`-Xms2g -Xmx2g`). Memory and idle CPU are measured in a trial of their own with the default heap, whose size depends on the memory of the machine. `trials.json` records the options and the version of the JVM.

## Output

| File | Content |
| --- | --- |
| `results.json` | The time or rate of each scenario, with the fields of the `results.json` of `benchmarks/actor-compare` and `benchmarks/stream-compare`, and `p999`. |
| `resource-results.json` | Memory and CPU time, with the fields of the `resource-results.json` of the same benchmarks. |
| `trials.json` | What every process printed: all samples, CPU time in user and kernel mode, warm-up time, and for the JVM the number and time of garbage collections and the time of the JIT compiler while the samples were taken. |

The [columns](../actor-compare/README.md#statistics-tables) are defined as in `benchmarks/actor-compare`. Note these points:

- A sample is the mean of 500 batches, so the percentiles describe the spread of the samples and **not the latency of single messages or elements**. A full run has 45 samples per scenario, so `p99` and `p999` lie between the two slowest (or, for a rate, fastest) samples.
- `low` and `high` enclose the median with 95% confidence, from the order statistics of the samples. Samples of one process depend on each other, so the real uncertainty is larger.
- `req_per_s` is the rate at the mean time.
- `resource-results.json` holds only what means the same on both sides: `max_rss_kib`, `idle_cpu_pct`, and the CPU load, CPU time per million messages or elements and kernel share of the three message scenarios and of the six stream scenarios. The heap figures of the Rust benchmarks come from a counting allocator and have no JVM counterpart.
- CPU time and RSS come from `getrusage(RUSAGE_SELF)` on both sides. They include every thread of the process, so also the garbage collector and the JIT compiler. `cpu_batches` is the number of measured batches, and `warm_up_batches` leaves out the additional warm-up of the JVM.
- `ping_pong` with one actor thread says little about the speed of an application. Compare figures only within one run.

`xtask bench-report` does not know this suite yet.

## Dependencies and Licenses

The harness is written for this benchmark. It does not use JMH, which is licensed under the GPL, and no code or design of it was consulted. The scenarios come from this repository, and the use of Pekko follows the source and the documentation of Apache Pekko v2.0.0.

Scala 3.9 is the latest LTS line that Apache Pekko v2.0.0 runs its tests on; its artifacts are published with Scala 3.3.9, whose libraries 3.9 can use.

[`dependencies.lock`](dependencies.lock) lists every artifact that the build resolves, the Scala compiler and its tools included, with its version, SHA-256 and SPDX license. `sbt dependencyAuditCheck` compares the resolved artifacts with it and runs before every compilation and test, and before `run.sh` measures. It fails when

- an artifact is missing, new or changed, or
- the license in a POM is not one of `Apache-2.0`, `MIT`, `BSD-2-Clause`, `BSD-3-Clause`, `Unicode-3.0` and `MPL-2.0`. Unknown names, unknown URLs and missing licenses fail as well. The only exception is `MIT-0` for `org.reactivestreams:reactive-streams`, which `pekko-stream` needs. No other artifact may carry it.

The audit does not cover sbt itself and the JDK, which are tools and not part of this repository. The dependencies of the driver are checked by `cargo deny` like those of every other `Cargo.lock`.

After you change a dependency, run `sbt dependencyAuditUpdate` in this directory and review every changed row. Renovate proposes updates of sbt, Scala 3.9 and ScalaTest, and needs the same step. It never updates Pekko.
