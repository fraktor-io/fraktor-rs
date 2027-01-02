# fraktor-rs and Apache Pekko on the JVM

English | [日本語](README.ja.md)

Compares `fraktor-rs` with Apache Pekko v2.0.0 on the JVM (#4187). One driver runs both, alternately and on the same machine. It covers the four default scenarios of `benchmarks/actor-compare`, for the classic and for the typed actors, and the six scenarios of `benchmarks/stream-compare`. Two more suites cover what matters when a server runs: the [latency of single requests](#tail-latency) for two garbage collectors, and [start, memory and size](#cold-start-memory-and-size) of a process.

[`benchmarks/actor-compare`](../actor-compare/README.md) and [`benchmarks/stream-compare`](../stream-compare/README.md) compare Rust implementations. Do not put their figures next to these: they come from other runs, and there the warm-up is too short for a JVM.

## Running

You need a JDK 25 (Eclipse Temurin is the reference), `sbt`, and the Rust toolchain of this repository. Run from the repository root, on a machine with no other heavy work running:

```sh
export JAVA_HOME=/path/to/jdk-25
benchmarks/pekko-compare/run.sh --smoke /tmp/pekko-compare-smoke
benchmarks/pekko-compare/run.sh /tmp/pekko-compare
benchmarks/pekko-compare/run.sh --suite typed /tmp/pekko-compare-typed
benchmarks/pekko-compare/run.sh --suite stream /tmp/pekko-compare-stream
benchmarks/pekko-compare/run.sh --suite tail /tmp/pekko-compare-tail
benchmarks/pekko-compare/run.sh --suite cold /tmp/pekko-compare-cold
```

`--suite` chooses what is compared. Without it, the classic actors are measured.

| `--suite` | Implementations |
| --- | --- |
| `classic` | `fraktor_classic_std` and `pekko_classic_jvm` |
| `typed` | `fraktor_typed_std` and `pekko_typed_jvm` |
| `stream` | `fraktor_stream_std` and `pekko_stream_jvm` |
| `tail` | `fraktor_classic_std`, `pekko_classic_jvm_g1gc` and `pekko_classic_jvm_zgc` |
| `cold` | `fraktor_classic_std` and `pekko_classic_jvm` |
| `all` | all of them, in one run |

`--smoke` takes seconds after the build. It shows that both sides work; its figures mean nothing. The full run takes about 10 minutes for `classic` and for `typed`, about 15 minutes for `stream`, about 10 minutes for `tail`, and about 1 minute for `cold`. Those of `stream` and `tail` are estimated from single trials. `run.sh` exits 1 when a trial fails, after it has run the other trials and written the files.

To measure one scenario of the JVM side only, run this in `benchmarks/pekko-compare`. The argument is `ping_pong`, `tell_throughput`, `mpsc_contention`, `spawn_lifecycle` or `resources`, with `--smoke` before it for a quick check and `--suite typed` before it for the typed actors. With `--suite stream` it is one of the [stream scenarios](#streams) or `resources`, with `--suite tail` `tail_steady` or `tail_alloc_heavy`, and with `--suite cold` `density_1k`, `density_10k` or `density_100k`. The cold start has a main class of its own, `fraktor.bench.pekko.ColdStart`. The trial prints its figures as JSON on the last line of standard output:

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

### Tail Latency

`--suite tail` measures every request on its own. The JVM runs once with G1 (`-XX:+UseG1GC`) and once with ZGC (`-XX:+UseZGC`), and both take turns with `fraktor-rs`. [`TailLoad.scala`](src/main/scala/fraktor/bench/pekko/TailLoad.scala) and [`tail.rs`](driver/src/tail.rs) do the same work:

1. A thread sends a request to the handler every 20 µs, which is 50,000 per second, whether or not the earlier ones are answered.
2. The handler computes the response and sends it to the recorder.
3. The recorder notes the time **since the request was due**. A pause therefore delays every request that falls into it. With a sender that waits for each response, a pause of 50 ms would count as one slow request.

| Scenario | Payload of a request and of its response | Kept |
| --- | --- | --- |
| `tail_steady` | none | nothing |
| `tail_alloc_heavy` | 512 words of 64 bits each, 4 KiB, newly allocated and written for every message | the latest 4,096 responses, 16 MiB |

Both sides allocate each payload, write all of it, read all of it, and give up the oldest response for each new one. Every word goes into the checksum, so neither side can skip the work. Together the payloads are about 400 MB/s. Both actors run on the one dispatcher thread.

A full trial warms up with 200,000 requests and measures 1,000,000, of which 1,000 lie above p99.9. A run has three trials of each implementation. The JVM also has to become [steady](#all-suites). The growth of the heap does not count there, because responses that are kept for a while grow old and fill the heap until the collector cleans it up.

A trial fails when a request is lost, a response is wrong, or the requests take more than 5% longer or 1% less than their schedule. The latencies of an overloaded system only show how long the trial was. `--smoke` does not check whether the system keeps up.

**Garbage collector.** The JVM reads the names of its `GarbageCollectorMXBean`s and derives the name of the implementation from them, and the driver compares that name with the one it asked for. An option that has no effect fails the trial, and so does any other collector.

**Pauses.** The beans report the start and the end of every pause. For ZGC only the beans for pauses count, not those for cycles, during which the application runs. Times are whole milliseconds, so the pauses of ZGC often count as 0 ms. The clock of the beans starts some milliseconds after that of `RuntimeMXBean.getUptime`, by a different amount in each process. The harness compares it with `System.nanoTime` by calling `System.gc()` five times before the warm-up.

Compare these two figures to see whether pauses cause the spikes:

- `slowest_in_gc_pct`: the share of the slowest 0.1% of the requests that were under way during a pause;
- `requests_in_gc_pct`: the same share of all requests.

If both are similar, something else causes the spikes, for example the scheduler of the operating system. Each pause is extended by 1 ms at both ends, for the rounding. Time that ZGC makes a thread wait for memory is not a pause and does not show here.

### Cold Start, Memory and Size

`--suite cold` starts a new process for every figure. The JVM has its default options, apart from `-XX:+UseG1GC` and the access to native functions. In particular it has the default heap, and no class data archive or ahead-of-time cache of the application.

| Trial | What is measured |
| --- | --- |
| `cold_ttfm` | The time from right before the start of the process to the first reply of an actor, and the memory after it. Each round starts 10 processes of each implementation in turn. |
| `density_1k`, `density_10k`, `density_100k` | The resident memory with 1,000, 10,000 and 100,000 idle actors, each of which has answered one message. With `--smoke` there are 16, 64 and 128. |
| `artifact_size` | The size of the program, and of the runtime that it needs besides the operating system. |

- **Cold start.** The process prints a line as soon as the actor has answered, and the driver takes the time when it reads that line. Nothing is warmed up. The files are usually in the cache of the operating system, so this is not the first start after a boot.
- **Density.** The memory is read 1 s after the last actor has answered. `bytes_per_actor` is the growth since the start of the actor system, divided by the number of actors. It includes what the harness holds for each actor, on both sides. On the JVM it also includes garbage that is not collected yet, because `System.gc()` is not called. A server does not do that either.
- **Crossover.** The fixed memory of the JVM weighs less with every actor, so the smaller side may change. `cold.density` in `results.json` names the implementation with the smaller median for each number of actors (`smallest`), and the pairs of numbers between which it changes (`crossovers`). An empty list means that it is the same for all three numbers.
- **Size.** For `fraktor-rs` it is the release binary of the driver. For Pekko it is the sum of all JAR files on the class path, and `runtime_size_kib` is the complete JDK in `JAVA_HOME`. A runtime made by `jlink` is smaller. Both sides contain the harness and the code of every suite, and neither is stripped.
- **Container images.** The harness builds and downloads none. To measure existing ones, name them in `FRAKTOR_IMAGE` and `PEKKO_IMAGE`. `cold.images` in `results.json` then has the size of `docker image save` after `gzip`. Without a name or without a Docker daemon the size is `null`, `skipped` says why, and the run still succeeds. If the daemon does not have the image, the run fails at once.

### CPU Time

`resource-results.json` has the CPU load (`<scenario>_cpu_pct`, 100% is one core) and the CPU time per million messages for `classic`, `typed`, `stream` and `tail`. It is called `<scenario>_cpu_ms_per_1m_msg` for the actors, `_cpu_ms_per_1m_elem` for the streams, and `_cpu_ms_per_1m_messages` for `tail`, where a request and its response are two messages.

- The throughput suites run as fast as they can. `tail` has the same fixed rate on all sides, so `tail_steady_cpu_pct` is the load of a service at a constant rate.
- In `tail` the sending thread waits actively for the moment of the next request. Its CPU time is measured separately and left out. That also leaves out the cost of sending the requests, on both sides. The threads of the garbage collector and of the JIT compiler are included.

### All Suites

All modules of Pekko share the class path of the JVM side. The `reference.conf` of `pekko-stream` adds the system materializer to every actor system, and that of `pekko-actor-typed` adds the typed extensions and the SLF4J logger. `Backend.config` in [`Protocol.scala`](src/main/scala/fraktor/bench/pekko/Protocol.scala) therefore loads only what the measured API needs. Only the serializers of the other modules remain registered.

**Work is checked, not assumed.** Each actor counts its messages and adds up their values, and every batch compares both with the expected result. A trial fails when a message is lost, a value is wrong, a reply takes longer than 30 s, or Pekko reports a dead letter, which includes the messages left in the mailboxes at the end. The sums also keep the compilers from removing the work. The tests run the scenarios with actors that drop a message, that count without reading, and that never answer, and expect the matching error. A stream reports the number of its elements and a checksum when it completes, and every batch checks both. The tests run the streams with an element missing, with two elements swapped and without aggregation, and expect the matching error.

**Warm-up.** Every trial outside the `cold` suite runs 1,000 batches before its first sample. The JVM then goes on until it is steady, which takes at least 10 s:

- the throughput of the latest five windows of 1 s differs by at most 5% of their median;
- the JIT compiler was busy for at most 1% of that time;
- the heap in use after a garbage collection did not grow by more than 5% in them. Without two collections in these windows there is nothing to compare, and the rule does not apply.

A JVM that is not steady after 120 s fails the trial. Only the `cold` suite measures a cold JVM, and it does nothing else.

**Stalls.** A trial has no fixed time limit as long as it makes progress. When no batch and no other step ends for 90 s, the process reports the stall and exits 1.

**Order.** Every trial is a process of its own and runs one scenario. The implementations of a suite take turns, and the order moves on by one place from round to round, so that each of them runs first equally often. A full run has 3 rounds, in the throughput suites with 15 samples of 500 batches per scenario.

**JVM options.** Scenarios run with G1, and in the `tail` suite also with ZGC, and a heap of 2 GiB (`-Xms2g -Xmx2g`). Memory and idle CPU are measured in trials of their own with the default heap, whose size depends on the memory of the machine. So is everything in the `cold` suite. `trials.json` records the options and the version of the JVM.

## Output

| File | Content |
| --- | --- |
| `results.json` | The time or rate of each scenario, with the fields of the `results.json` of `benchmarks/actor-compare` and `benchmarks/stream-compare`, and `p999`. |
| `resource-results.json` | Memory and CPU time, with the fields of the `resource-results.json` of the same benchmarks. |
| `trials.json` | What every process printed: all samples, CPU time in user and kernel mode, warm-up time, and for the JVM the number and time of garbage collections and the time of the JIT compiler while the samples were taken. |

The [columns](../actor-compare/README.md#statistics-tables) are defined as in `benchmarks/actor-compare`. Note these points:

- A sample is the mean of 500 batches, so the percentiles describe the spread of the samples and **not the latency of single messages or elements**. A full run has 45 samples per scenario, so `p99` and `p999` lie between the two slowest (or, for a rate, fastest) samples.
- `low` and `high` enclose the median with 95% confidence, from the order statistics of the samples. Samples of one process depend on each other, so the real uncertainty is larger.
- `req_per_s` is the rate at the mean time. For `tail` it is the number of requests divided by the time they took.
- The rows of `tail` show the **latency of single requests**, of all trials together. Latencies are rounded down to 8 significant bits, by at most 0.8%. `low` and `high` come from the medians of the processes, because requests that follow one another are not independent. `<scenario>_p99_us`, `_p999_us`, `_max_us` and `_spike_ratio` (p99.9 divided by p50) in `resource-results.json` show how much they differ from process to process.
- Every metric of a suite has a row for each of its implementations. `fraktor-rs` has no garbage collector, so its `gc_pause` rows and the two shares are 0.
- For `cold_ttfm`, one sample is one process. The memory rows have one value per round, the median of its processes.
- `resource-results.json` holds only what means the same on both sides: `max_rss_kib`, `idle_cpu_pct`, and the CPU load, CPU time per million messages or elements and kernel share of the three message scenarios and of the six stream scenarios. The heap figures of the Rust benchmarks come from a counting allocator and have no JVM counterpart.
- CPU time and RSS come from `getrusage(RUSAGE_SELF)` on both sides. They include every thread of the process, so also the garbage collector and the JIT compiler. `cpu_batches` is the number of measured batches, and `warm_up_batches` leaves out the additional warm-up of the JVM.
- `ping_pong` with one actor thread says little about the speed of an application. Compare figures only within one run.

`xtask bench-report` does not know these suites yet. `results.json` has two additional objects: `tail` with the offered rate, and `cold` with the density and the images. The fields of `resource-results.json` are the same for all suites. Its setting `actors` is 0 when neither `classic` nor `typed` is measured.

## Sources in Apache Pekko v2.0.0

| Subject | Source |
| --- | --- |
| One actor thread: both limits are set to 1, because the defaults are 8 and 64 | `actor/src/main/resources/reference.conf:478,486` |
| `throughput = 5` | `actor/src/main/resources/reference.conf:622` |
| An actor handles up to that many messages before its thread goes on to another one | `actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:277-292` |
| The default mailbox has no limit, so a paused system queues all requests | `actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:677` |
| `ActorRef.noSender` and `tell` | `actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:42,139` |
| The default heap is a fraction of the memory of the container | `docs/src/main/paradox/additional/deploying.md:44-45` |

## Dependencies and Licenses

The harness is written for this benchmark. It does not use JMH, which is licensed under the GPL, and no code or design of it was consulted. The scenarios come from this repository, and the use of Pekko follows the source and the documentation of Apache Pekko v2.0.0.

Scala 3.9 is the latest LTS line that Apache Pekko v2.0.0 runs its tests on; its artifacts are published with Scala 3.3.9, whose libraries 3.9 can use.

[`dependencies.lock`](dependencies.lock) lists every artifact that the build resolves, the Scala compiler and its tools included, with its version, SHA-256 and SPDX license. `sbt dependencyAuditCheck` compares the resolved artifacts with it and runs before every compilation and test, and before `run.sh` measures. It fails when

- an artifact is missing, new or changed, or
- the license in a POM is not one of `Apache-2.0`, `MIT`, `BSD-2-Clause`, `BSD-3-Clause`, `Unicode-3.0` and `MPL-2.0`. Unknown names, unknown URLs and missing licenses fail as well. The only exception is `MIT-0` for `org.reactivestreams:reactive-streams`, which `pekko-stream` needs. No other artifact may carry it.

The audit does not cover sbt itself and the JDK, which are tools and not part of this repository. The dependencies of the driver are checked by `cargo deny` like those of every other `Cargo.lock`.

After you change a dependency, run `sbt dependencyAuditUpdate` in this directory and review every changed row. Renovate proposes updates of sbt, Scala 3.9 and ScalaTest, and needs the same step. It never updates Pekko.
