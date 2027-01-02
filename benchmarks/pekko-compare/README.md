# Apache Pekko on the JVM, for the comparison with fraktor-rs

English | [日本語](README.ja.md)

Runs the four default scenarios of [`benchmarks/actor-compare`](../actor-compare/README.md) on the classic actors of Apache Pekko v2.0.0 (#4187). It is a Scala 3 and sbt harness that does the same work with the same checks as the Rust benchmark.

This directory holds the JVM side only. Do not put its figures next to those of `benchmarks/actor-compare`: they come from other runs, and there the warm-up is too short for a JVM. A tool that measures both sides in one run is planned in #4187.

## Running

You need a JDK 25 (Eclipse Temurin is the reference) and `sbt`. Run from this directory:

```sh
export JAVA_HOME=/path/to/jdk-25
sbt --server --java-home "$JAVA_HOME" dependencyAuditCheck
sbt --server --java-home "$JAVA_HOME" test
```

`--server` runs sbt in this process, so that no sbt server stays behind. `test` skips suites whose result sbt has cached; `testFull` runs all of them.

To measure one scenario, write the class path and start the JVM directly. The argument is `ping_pong`, `tell_throughput`, `mpsc_contention`, `spawn_lifecycle` or `resources`:

```sh
sbt --server --java-home "$JAVA_HOME" writeRuntimeClasspath
"$JAVA_HOME/bin/java" --enable-native-access=ALL-UNNAMED -XX:+UseG1GC -Xms2g -Xmx2g \
  -cp "$(cat target/runtime.classpath)" fraktor.bench.pekko.Main ping_pong
```

With `--smoke` before the name, a trial takes about a second. It shows that the scenario works; its figures mean nothing. A failed trial prints its reason to standard error and exits 1. Measure only on a machine with no other heavy work running.

## What Is Measured

[`Scenarios.scala`](src/main/scala/fraktor/bench/pekko/Scenarios.scala) repeats the [scenarios of `benchmarks/actor-compare`](../actor-compare/README.md#measured-scenarios) with the same message counts, senders and checks.

| Scenario | One batch |
| --- | --- |
| `ping_pong` | 1,000 round trips between two actors, one in flight |
| `tell_throughput` | 10,000 messages from one thread to one actor |
| `mpsc_contention` | 2,500 messages from each of 4 threads to one actor |
| `spawn_lifecycle` | 1,000 actors are created, answer one message each, and stop |

The settings match those of `fraktor_classic_std` in that benchmark:

| Setting | `fraktor_classic_std` | `pekko_classic_jvm` |
| --- | --- | --- |
| Actor threads | `ForkJoinExecutorFactory::new(1)` | `fork-join-executor` with `parallelism-min = parallelism-max = 1` |
| Messages per turn | `Throughput::new(5)` | `throughput = 5` |
| Mailbox | default, unbounded | default, unbounded |
| Sender | `no_sender()` | `ActorRef.noSender` |
| Supervision of the actors | stopping strategy | stopping strategy |

Every send creates a new immutable message on both sides.

**Work is checked, not assumed.** Each actor counts its messages and adds up their values, and every batch compares both with the expected result. A trial fails when a message is lost, a value is wrong, a reply takes longer than 30 s, or Pekko reports a dead letter, which includes the messages left in the mailboxes at the end. The sums also keep the compilers from removing the work. The tests run the scenarios with actors that drop a message, that count without reading, and that never answer, and expect the matching error.

**Warm-up.** Every trial runs 1,000 batches before its first sample. The JVM then goes on until it is steady, which takes at least 10 s:

- the throughput of the latest five windows of 1 s differs by at most 5% of their median;
- the JIT compiler was busy for at most 1% of that time;
- the heap in use after a garbage collection did not grow by more than 5% in them. Without two collections in these windows there is nothing to compare, and the rule does not apply.

A JVM that is not steady after 120 s fails the trial. It is never measured cold.

**Stalls.** A trial has no fixed time limit as long as it makes progress. When no batch and no other step ends for 90 s, the process reports the stall and exits 1.

**One trial, one process.** A trial runs one scenario and takes 15 samples of 500 batches, so that no scenario affects the JIT compiler or the heap of another. The trial `resources` measures memory and idle CPU instead: it runs a few batches, holds 1,000 idle actors for 1 s, and then reads the CPU time of the next 200 ms. Run it without `-Xms` and `-Xmx`, because a fixed heap would decide the result.

## Output

A trial prints one JSON object as the last line of standard output:

| Field | Content |
| --- | --- |
| `implementation` | `pekko_classic_jvm` |
| `trial` | The scenario, or `resources`. |
| `samples_ns` | The mean time of one batch in each sample, in nanoseconds. Empty for `resources`. |
| `figures` of a scenario | `measured_batches`; `wall_ns`, `cpu_user_ns` and `cpu_system_ns` of all samples together; `warm_up_windows` and `warm_up_ms` of the steady-state check; `gc_count`, `gc_time_ms` and `jit_time_ms` while the samples were taken. |
| `figures` of `resources` | `held_actors`, `idle_cpu_pct` and `max_rss_kib`. |
| `jvm` | Version, vendor and garbage collectors of the JVM. |

A sample is the mean of 500 batches, so the samples show the spread between batches and **not the latency of single messages**. CPU time and RSS come from `getrusage(RUSAGE_SELF)`, as in `benchmarks/actor-compare`. They include every thread of the process, so also the garbage collector and the JIT compiler.

## Dependencies and Licenses

The harness is written for this benchmark. It does not use JMH, which is licensed under the GPL, and no code or design of it was consulted. The scenarios come from this repository, and the use of Pekko follows the source and the documentation of Apache Pekko v2.0.0.

Scala 3.9 is the latest LTS line that Apache Pekko v2.0.0 runs its tests on; its artifacts are published with Scala 3.3.9, whose libraries 3.9 can use.

[`dependencies.lock`](dependencies.lock) lists every artifact that the build resolves, the Scala compiler and its tools included, with its version, SHA-256 and SPDX license. `sbt dependencyAuditCheck` compares the resolved artifacts with it and runs before every compilation and test, and before `writeRuntimeClasspath`. It fails when

- an artifact is missing, new or changed, or
- the license in a POM is not one of `Apache-2.0`, `MIT`, `BSD-2-Clause`, `BSD-3-Clause`, `Unicode-3.0` and `MPL-2.0`. Unknown names, unknown URLs and missing licenses fail as well. The only exception is `MIT-0` for `org.reactivestreams:reactive-streams`, which `pekko-stream` needs; the present build does not resolve it.

The audit does not cover sbt itself and the JDK, which are tools and not part of this repository.

After you change a dependency, run `sbt dependencyAuditUpdate` in this directory and review every changed row.
