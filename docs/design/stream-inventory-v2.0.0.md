# Apache Pekko v2.0.0 `pekko-stream` Porting Preparation Inventory (#1842)

English | [日本語](stream-inventory-v2.0.0.ja.md)

- Created: 2026-12-07
- Upstream baseline: Apache Pekko `v2.0.0` (commit `9fbd2283b1cf701c90a1223bf621942c191db61f`)
- Script: `ledger/tools/stream_inventory.py` (`stream_inventory_specs.py` / `stream_inventory_ledger.py` / `stream_inventory_deps.py` / `stream_inventory_git.py`, merged to `main` in `#1915`)
- Ledger: `ledger/nodes.yaml` (synchronized in `#1915` to 305 stream nodes [`unported`: 300, `do_not_port`: 5]; 13 node counts re-synchronized in `#2002` after `#1924`)
- Plan: [stream-port-plan.md](stream-port-plan.md)
- Policy: **This document does not decide whether to exclude any item (exclusion requests are submitted to the owner for approval).** It records the factual basis for decision-making: upstream spec/case counts, actor dependencies and their status in `fraktor-rs`, and a three-column breakdown of JVM/Scala-specific candidates.

---

## 1. Spec Nodes and Cases (Upstream Pekko v2.0.0 / `9fbd2283b1`)

### 1.1 Module Summary

Counting method: `ledger/tools/stream_inventory.py specs --ref v2.0.0` scanned 325 `.scala` / `.java` files under `src/test` across the 6 modules of Pekko `v2.0.0` (`9fbd2283b1cf701c90a1223bf621942c191db61f`: `stream`, `stream-testkit`, `stream-tests`, `stream-tests-tck`, `stream-typed`, `stream-typed-tests`) and extracted **300 files** matching `(Spec|Test|Tests|Suite)\.(scala|java)$` as Spec/Test nodes (the remaining 25 files are helpers, fixtures, or docs samples, plus 9 non-code resource files). Case counts are statically extracted counts (Scala `"..." in`, `s"..." in`, `it should/must`, `test("...")`, `@Test def`; Java `@Test`, `@ParameterizedTest`, `@RepeatedTest`). Dynamically generated cases from loops or superclass inheritance are not included in static extraction.

| Module | `src/main` | Spec/Test Total | Scala | Java | Static Cases Total | Scala Cases | Java `@Test` | `ledger_scala_cases` ok / fail | TCK | 0 Static Cases | Helpers | Resources |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `stream` | 255 | 0 | 0 | 0 | 0 | 0 | 0 | 0 / 0 | 0 | 0 | 0 | 0 |
| `stream-testkit` | 13 | 4 | 4 | 0 | 25 | 25 | 0 | 1 / 3 | 0 | 2 | 7 | 1 |
| `stream-tests` | 0 | 264 | 233 | 31 | 2973 | 2662 | 311 | 147 / 86 | 0 | 7 | 8 | 7 |
| `stream-tests-tck` | 0 | 24 | 24 | 0 | 0 | 0 | 0 | 0 / 24 | 24 | 24 | 5 | 0 |
| `stream-typed` | 12 | 7 | 4 | 3 | 24 | 21 | 3 | 0 / 4 | 0 | 2 | 5 | 1 |
| `stream-typed-tests` | 0 | 1 | 1 | 0 | 22 | 22 | 0 | 0 / 1 | 0 | 0 | 0 | 0 |
| **Total** | **280** | **300** | **266** | **34** | **3044** | **2730** | **314** | **148 / 118** | **24** | **35** | **25** | **9** |

### 1.2 Gaps in Existing Script (`ledger_scala_cases.py`) and Unverified Counts (#1846, #1924)

- After `#1924`, `ledger/tools/ledger_scala_cases.py` reports `accounted=True` for **148** and `accounted=False` for **118** of the 266 Scala files (`#1924` stopped treating unreadable specs as 0-case passes, turning 0-case false positives such as the 24 TCK files, `ScriptedTest`/`StreamSpec`, and `GraphInterpreterPortsSpec` into `accounted=False`, while making 60 additional files readable; remaining parser extensions are tracked in `#1846`):
  1. `"..." should {` / `when {` / `can {` blocks are unsupported
  2. Variants such as `in assertAllStagesStopped {`, `in new Setup {`, and `in pending` are unsupported
  3. String interpolation `s"..."` and loop/helper-generated cases are unsupported
  4. Java JUnit 5/4 is unsupported (34 files, 314 `@Test` cases)
  5. Reactive Streams TCK inherited tests are unsupported (`stream-tests-tck`, 24 files, `org.reactivestreams:reactive-streams-tck:1.0.4`)
- On `main` right after `#1915`, `draft-ledger --dry-run` reported **212 files** with unverified counts; re-running after `#1924` reduced this to **152 files** (118 Scala `accounted=False` [including 24 TCK] + 34 Java). Among the 60 newly readable files, 13 nodes whose `test_cases_approx` differed from upstream v2.0.0 were synchronized in `#2002`.

### 1.3 Breakdown of Files with 0 Statically Extracted Cases (35 Files Total)

- Reactive Streams TCK subclasses (24 files): `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/*Test.scala`
- Abstract base classes / fixtures (3 files): `stream-testkit/.../ScriptedTest.scala`, `stream-testkit/.../StreamSpec.scala`, `stream-tests/.../StreamTest.java`
- Java compile-only tests (no `@Test`, 5 files): `FlowLogWithMarkerTest.java`, `SourceRunWithTest.java`, `SourceUnfoldTest.java`, `ActorFlowCompileTest.java`, `ActorSourceSinkCompileTest.java`
- Parent-spec subclasses (3 files): `DeflateAutoFlushSpec.scala`, `GzipAutoFlushSpec.scala`, `ZstdAutoFlushSpec.scala`

---

## 2. Ledger Synchronization Results (#1915, #2002)

- `ledger/nodes.yaml` now contains **305** stream nodes (`unported`: 300, `do_not_port` deleted in v2.0.0: 5). Non-stream nodes (1,012) are unchanged. In `#2002`, `test_cases_approx` for the 13 nodes newly readable after `#1924` was verified against upstream Pekko v2.0.0 and synchronized (unverified counts reduced from 212 to 152).
- `ledger/nodes.yaml` does not carry a `quint` column; Quint links live in per-domain `specs/requirements/<domain>/links.yaml` (`#1416`).

---

## 3. Actor Dependencies in `stream/src/main` (and `stream-typed/src/main`)

Counting method: `uv run --with pyyaml python3 ledger/tools/stream_inventory.py deps --ref v2.0.0` scanned all **223** `.scala`/`.java` files in `stream/src/main` + `stream-typed/src/main` of Pekko `v2.0.0` (`9fbd2283b1`) and classified imports and key symbol calls into 11 feature groups.

### 3.1 Dependencies, `fraktor-rs` Status, and Unported Actor Feature Counts by Feature Group

| # | Dependent Actor Feature Group | Upstream Hits (Files / Lines) | Representative Upstream `file:line` (Pekko v2.0.0) | `fraktor-rs` Implementation Status | Relevant `ledger/nodes.yaml` Status (green / red / unported / other) | Unported Dependent Actor Features | Open Temporary Divergences in `docs/pekko-differences.md` | Related Issues |
|---:|---|---:|---|---|---|---:|---|---|
| 1 | Materializer and `ActorSystem` / `ExtendedActorSystem` / `ClassicActorSystemProvider` / `ExtensionId` | 24 / 135 | `stream/.../SystemMaterializer.scala:27,41,65`<br>`stream/.../Materializer.scala:22`<br>`stream/.../ActorMaterializer.scala:25`<br>`stream/.../impl/ActorMaterializerImpl.scala:176` | `ExtensionId` and `ActorSystem` implemented. **`ClassicActorSystemProvider` unimplemented** | 3 (1 / 0 / 2 / 0)<br>`ExtensionSpec` green; `ActorSystemSpec`, `LocalActorRefProviderSpec` unported | **1** (`ClassicActorSystemProvider`) | None | `#1881` |
| 2 | Dispatchers (`Dispatchers` lookup, `default-blocking-io-dispatcher`, `internal-dispatcher`, `AbstractNodeQueue`) | 6 / 7 | `stream/.../SystemMaterializer.scala:30`<br>`stream/.../impl/PhasedFusingActorMaterializer.scala:36`<br>`stream/.../impl/BoundedSourceQueue.scala:22`<br>`stream/.../scaladsl/Hub.scala:33` | Default dispatcher and lookup exist. **`internal-dispatcher`, `default-blocking-io-dispatcher`, and parent inheritance `..` unimplemented** | 28 (5 / 2 / 20 / dnp 1)<br>`DispatchersSpec` red; `DispatcherShutdownSpec` etc. unported | **2** (built-in blocking-io / internal dispatchers, parent inheritance `..`) | `#256`, `#1566`, `#1224`, `#259` | `#256`, `#1224`, `#1268`, `#1566`, `#259`, `#1831` |
| 3 | Scheduler (`scheduleOnce` / `scheduleWithFixedDelay` / `Cancellable`) | 23 / 91 | `stream/.../Materializer.scala:23`<br>`stream/.../impl/ActorMaterializerImpl.scala:139`<br>`stream/.../impl/FanoutPublisherBridgeStage.scala:94`<br>`stream/.../impl/RetryFlowCoordinator.scala:151` | `Scheduler` / `Cancellable` / `schedule_once` implemented. Timer dispatcher routing work ongoing | 1 (0 / 1 / 0 / 0)<br>`SchedulerSpec` red | **0** (core implemented; dispatcher integration tracked in `#1226`) | `#1187` | `#1226`, `#1187` |
| 4 | Supervision and actor creation (`systemActorOf` / `actorOf` / `Props` / `SupervisorStrategy` / `watch` / `Terminated`) | 21 / 87 | `stream/.../SystemMaterializer.scala:65` (`systemActorOf`)<br>`stream/.../impl/ActorMaterializerImpl.scala:62`<br>`stream/.../impl/ActorRefSinkStage.scala:52` (`.watch`) | `system_actor_of`, `Props`, `SupervisorStrategy`, `DeathWatch` implemented | 10 (5 / 2 / 3 / 0)<br>`DeathWatchSpec`, `ActorLifeCycleSpec`, etc. green; `SupervisorSpec` red; `Backoff*` unported | **1** (`BackoffSupervisor` / `RetrySupport::calculate_delay` `#1748`) | None | `#1748`, `#1269` |
| 5 | Stages using `ActorRef` (`Source.actorRef` / `Sink.actorRef` / `Status.Success` / `Status.Failure` / `PoisonPill` / `watch`) | 21 / 57 | `stream/.../impl/ActorRefBackpressureSinkStage.scala:29`<br>`stream/.../impl/ActorRefSinkStage.scala:52`<br>`stream-typed/.../scaladsl/ActorSource.scala:59` | `ActorRef`, `Status`, `PoisonPill`, `watch` implemented | 1 (0 / 1 / 0 / 0)<br>`ActorRefSpec` red | **0** (classic core implemented) | None | `#1269`, `#1404` |
| 6 | `ask` and `pipe` (`pekko.pattern.ask` / `extended.ask` / `pipeTo` / `StatusReply` / `AskTimeoutException` / `RetrySupport`) | 16 / 44 | `stream/.../SystemMaterializer.scala:31`<br>`stream/.../impl/ActorMaterializerImpl.scala:28`<br>`stream/.../impl/RetryFlowCoordinator.scala:20`<br>`stream-typed/.../scaladsl/ActorFlow.scala:23,44` | `ask`, `pipe_to`, `StatusReply`, `RetrySupport` implemented. **`extended.ask` (`replyTo` closure form) unimplemented** | 4 (0 / 3 / 1 / 0)<br>`AskSpec`, `PatternSpec`, `GracefulStopSpec` red; `PatternsTest` unported | **1** (`pattern.extended.ask` / `ExplicitAsk`) | `#1478`, `#1452`, `#1648` | `#1776`, `#1271`, `#1304`, `#1452`, `#1478`, `#1648` |
| 7 | `EventStream` and `Logging` (`LoggingAdapter` / `Logging` / `BusLogging` / `DeadLetter` / `LogMarker`) | 27 / 84 | `stream/.../Materializer.scala:29`<br>`stream/.../MaterializerLoggingProvider.scala:18`<br>`stream/.../Attributes.scala:34`<br>`stream/.../MapAsyncPartitioned.scala:28` | `EventStream`, `LoggingAdapter`, `MarkerLogging` implemented (6 specs green) | 12 (6 / 2 / 3 / dnp 1)<br>`EventStreamSpec`, etc. green; `LoggerSpec`, `Slf4jLoggerSpec` red | **0** (core implemented; details in `#1219`, `#1354`, `#1616`, `#1810`) | `#1219`, `#1354`, `#1616` | `#1219`, `#1270`, `#1354`, `#1616`, `#1810` |
| 8 | `CoordinatedShutdown` | 0 / 0 | 0 direct references (`SystemMaterializer` hangs under `/system` via `systemActorOf` and stops automatically on shutdown) | `CoordinatedShutdown` implemented | 1 (0 / 1 / 0 / 0)<br>`CoordinatedShutdownSpec` red | **0** (no direct dependency) | None | `#1229`, `#1391`, `#1439`, `#1572` |
| 9 | `Serialization` (`SerializerWithStringManifest` / `BaseSerializer` / `SerializationExtension` / `StreamRefSerializer`) | 1 / 4 | `stream/.../serialization/StreamRefSerializer.scala:23,29`<br>`stream/src/main/resources/reference.conf:210,220` | **Actor-side `Serializer` selection and `SerializationExtension` unported** | 12 (0 / 0 / 12 / 0)<br>8 `actor-tests/.../serialization/*` + 4 `serialization-jackson`, all unported | **1** (`SerializationExtension` / `SerializerWithStringManifest`) | None | `#1185`, `#1387`, `#1400` |
| 10 | `IO` / `TCP` / `ByteString` (`pekko.io.Tcp` / `IO(Tcp)` / `Inet` / `ByteString`) | 47 / 456 | `stream/.../scaladsl/Tcp.scala`<br>`stream/.../impl/io/ConnectionSourceStage.scala`<br>`stream/.../SslTlsOptions.scala:22` | `ByteString` mostly ported (4 specs green; `ByteStringSpec` red only on remaining serialization cases). **`IO(Tcp)` unported** | 28 (11 / 1 / 14 / nb 1, dnp 1)<br>`TcpConnectionSpec`, `TcpIntegrationSpec`, `TcpListenerSpec`, `CapacityLimitSpec` unported | **1** (`IO(Tcp)`) | None | `#1390`, `#1400` |
| 11 | Typed adapters (`stream-typed`: `ActorSource` / `ActorSink` / `ActorFlow` / `PubSub` / `toClassic`) | 8 / 27 | `stream-typed/.../scaladsl/ActorFlow.scala:22,38-44`<br>`stream-typed/.../scaladsl/ActorSource.scala:17,59`<br>`stream-typed/.../scaladsl/ActorSink.scala:18,43` | Internal `crates/fraktor-actor-typed/src/adapter/classic_ref.rs` exists, but **public `to_classic` / `to_typed` and `AdapterSpec` are unported** | 13 (0 / 2 / 11 / 0)<br>`AdapterSpec`, `PropsAdapterSpec`, `GuardianStartupSpec`, etc. unported | **1** (public typed <-> classic adapter API) | `#1311`, `#1335` | `#1882`, `#1177`, `#1334`, `#1389`, `#1394`, `#1397` |

**Total unported actor features:** 8 items (all tracked in issues: `#1881`, `#256`, `#1748`, `#1776`, `#1185`, `#1390`, `#1882`, plus timer dispatcher integration `#1226`). For phase assignments, see [stream-port-plan.md §5.2–5.3](stream-port-plan.md#53-actor-side-issues).

---

## 4. JVM/Scala-Specific Candidates (Decision Input, Exclusion Not Decided Here)

Whether to exclude any candidate is submitted to the owner for approval. This document records only the factual analysis: what each candidate protects, how Rust achieves (or can achieve) it with `file:line` references, and what substitute tests cover any remaining gap.

| Target Files / Cases (Count) | Purpose Protected | Evidence That Rust Achieves (or Can Achieve) It (`file:line`) | Substitute Tests for Any Remaining Gap |
|---|---|---|---|
| **`javadsl` Java test suite** (34 files: 31 in `stream-tests`, 3 in `stream-typed`; 314 static `@Test` cases + 5 compile-only + 1 abstract base `StreamTest.java`) | Ensures operators have the same semantics and type safety from the Java API (`CompletionStage`, `Pair`, `japi.function`, `Optional`) as from `scaladsl` | Rust has a single-language API (`Future`, tuples, `Fn`, `Option`); porting the `scaladsl` specs (233 files) covers all observable behavior (precedents: `docs/goals/issue-145-partial-function-builders.md`, `docs/decisions/ledger-schema-draft.md:116-150`) | Cross-check edge cases that have no identical check in `scaladsl` one by one and bring them into Rust integration tests |
| **Java compile-only tests** (5 files, 0 `@Test`: `FlowLogWithMarkerTest.java`, `SourceRunWithTest.java`, `SourceUnfoldTest.java`, `ActorFlowCompileTest.java`, `ActorSourceSinkCompileTest.java`) | Ensures Java generic variance and overload resolution compile without casts | Rust's type checker verifies generics and trait bounds at compile time (same as `crates/fraktor-actor-typed/src/`) | Once the Rust public API is fixed, verify key trait-bound combinations with `trybuild` or compile-pass tests under `tests/` |
| **`JavaFlowSupportCompileTest.java`** (1 case) and **`IterablePublisherViaJavaFlowPublisherTest.scala`** (TCK) | Ensures interoperability between JDK 9+ `java.util.concurrent.Flow` and Reactive Streams | Rust has no `java.util.concurrent.Flow`; async stream interop is handled by `futures_core::Stream` / `futures_sink::Sink` (or an extension equivalent to `crates/fraktor-actor-adaptor-tokio/`) | Place conversion tests (backpressure, cancellation, error propagation) against `futures::Stream` / `Sink` in the adaptor crate |
| **`DslConsistencySpec.scala`** (2 cases: transforming / materializing operators) | Uses reflection to ensure Scala and Java DSLs expose the same operator methods | Rust has a single DSL, so two-language divergence cannot occur structurally (public API implemented on single types in Phases 4–9 of `docs/design/stream-port-plan.md`) | Verify operator coverage via each operator spec in Phases 4–9; use `scripts/pub_api_diff.py` only as a helper to inspect added public items |
| **`DslFactoriesConsistencySpec.scala`** (1 case: `allows creating the same ${name}s as Scala DSL`) | Uses reflection to ensure Scala and Java DSLs expose the same factory methods | Rust has a single DSL with one family of `Source`/`Flow`/`Sink` factories (created in Phase 4 of `docs/design/stream-port-plan.md`) | Add an explicit coverage test in Phase 4 checking expected factory names and types (use `scripts/pub_api_diff.py` only as a helper to inspect additions) |
| **`ForComprehensionsCompileSpec.scala`** (7 cases: 4 `Source`, 3 `Flow`) | Ensures Scala `for`-comprehension syntax (`withFilter`/`map`/`flatMap`/`foreach`) compiles and runs on `Source`/`Flow` | Rust has no Scala `for`-comprehensions; method chaining (`.filter`/`.map`/`.foreach` in Phase 4, `.flat_map_concat` in Phase 7 per `docs/design/stream-port-plan.md:475`) provides equivalent composition | Add 4 type/behavior tests for `filter`/`map`/`RunnableGraph`/`Sink` composition in Phase 4 and 3 tests using `flat_map_concat` in Phase 7 |
| **`SourceLocationAttributeSpec.scala`** (1 case: `not throw NPE`) | Ensures reading the Scala lambda source-location attribute (`SourceLocation`) does not throw NPE on the JVM | Rust `#[track_caller]` + `core::panic::Location::caller()` guarantees a non-null reference at compile time (created in Phase 3 `Attributes` per `docs/design/stream-port-plan.md`) | Add a unit test in Phase 3 verifying that a `Location` captured via `#[track_caller]` can be stored in and read from `Attributes` |
| **`StreamAttributeDocSpec.scala`** (1 case: `be shown`) | Ensures documentation examples configuring `Attributes` compile and run | Actual `Attributes` behavior is verified by `AttributesSpec` in Phase 3, and doc example execution is handled by Rust doc-tests (created in Phase 3 per `docs/design/stream-port-plan.md`) | Run equivalent compile-and-execute checks via rustdoc examples (doc-tests) on `RunnableGraph::with_attributes` |
| **`SinkAsJavaStreamSpec.scala`** (7 cases) and the **Java Stream / Collector part of `StreamConvertersSpec.scala`** (22 cases) | Protects bidirectional conversion, close semantics, parallel aggregation, and error propagation between synchronous pull-based `java.util.stream.Stream`/`Collector` and async streams | Rust's standard `Iterator` / `IntoIterator` / `FromIterator` and `std::sync::mpsc` express the same observable behavior | Verify 29 equivalent Rust test cases for `Source::from_iterator` / `Sink::as_iterator` / `Sink::collect` |
| **`InputStream*` / `OutputStream*` specs** (4 Scala files, 47 cases + 3 `StreamConvertersSpec` IO cases + 4 Java files, 4 cases) | Protects bridging with blocking `InputStream` / `OutputStream` (blocking when full, double close, empty array ignored, upstream error propagation) | `std::io::Read` / `std::io::Write` with `crates/fraktor-actor-adaptor-std/` and the blocking dispatcher (`#256`) achieve the same semantics (kept separate from the `no_std` kernel) | Run 50 equivalent std tests against the `std::io::Read` / `std::io::Write` adaptors |
| **All 24 Reactive Streams TCK files** (`stream-tests-tck`: 15 Publisher, 4 SubscriberBlackbox, 1 SubscriberWhitebox, 4 IdentityProcessor) | Protects conformance to Reactive Streams 1.0.4 rules (Rules 1.x–4.x: demand accumulation, overflow, no delivery after cancel, termination, sync recursion limit) | JVM `reactive-streams-tck:1.0.4` (TestNG) cannot run in Rust, but GraphInterpreter port state transitions and demand/cancellation rules can be verified with Quint (same approach as `crates/fraktor-actor/specs/*.qnt`) + Rust MBT and property tests | Build per-rule Quint invariants for Reactive Streams 1.0.4 and a shared Rust verification harness exercising representative stages for the 24 targets |
| **`FileSinkSpec.scala`** (10 cases) and **`FileSourceSpec.scala`** (12 cases) | Protects async chunked file read/write, start offset, open options, `IOResult`, and handle release | Achievable with `std::fs::File` / `tokio::fs` + existing `ByteString` (`crates/fraktor-actor-kernel/src/kernel/util/byte_string/`) | Verify 22 equivalent cases in the std / tokio adaptor crate |
| **`TcpSpec.scala`** (28 cases) and **`TcpTest.java`** (3 cases) | Protects TCP bind, connect, half-close, idle timeout, backpressure, concurrent connection limits, and bind failures | `pekko.io.Tcp` is unported (`#1390`); in Rust a stream TCP adaptor can be built on `std::net` / `tokio::net` | Verify 28 equivalent cases in loopback TCP integration tests |
| **8 TLS spec files** (`TLSUtilsSpec` 5, `TlsSpec` 8, `TlsGraphStage*` 53, `TlsTransport*` 17, `TlsEngineSelectionSpec` 2 = 85 cases) | Protects TLS handshake, truncation detection, encrypt/decrypt backpressure, cancel ordering, and engine selection | Upstream depends on JDK `SSLEngine` and JVM `System.setProperty`. Pure-Rust TLS (`rustls`, etc.) will be prototyped in Phase 10 for transport/backpressure/cancel; the 2 `TlsEngineSelectionSpec` cases are JVM system-property specific | Decide on the 83 TLS cases after the Phase 10 prototype; replace the 2 `TlsEngineSelectionSpec` cases with Cargo feature / configuration tests |
| **10 Compression spec files** (`CoderSpec` 18, `CompressionSpec` 3, `Deflate*` 1, `Gzip*` 9, `Zstd*` 24, `CompressionWithoutZstdSpec` 1 = 56 cases) | Protects streaming gzip/deflate/zstd compression/decompression, `autoFlush`, `maxBytesPerChunk`, and behavior when zstd is absent | Achievable with `flate2` / `zstd` + `ByteString`. `CompressionWithoutZstdSpec` (1 case) checks the JVM classpath, which maps to a Rust Cargo feature (`--no-default-features`) | Run compression, decompression, `autoFlush`, and chunk-limit tests under both `zstd` feature enabled and disabled configurations |
| **`StreamRefsSpec.scala`** (27 cases, including 2 `StreamRefResolver` serialization cases) | Protects remote `SourceRef` / `SinkRef` handoff, backpressure, timeouts, cancellation/failure, and Protobuf serialization round-trips | Because `remote` and `SerializationExtension` (`#1185`) are unported, only the state machine over an in-memory transport mock and Protobuf wire compatibility can be built right now | Verify 25 cases over an in-memory transport mock plus 2 wire-format round-trip cases |
| **`MaterializerStateSpec.scala`** (5 cases) | Protects `StreamSnapshot` diagnostics of running streams | Implementable in Rust as a Materializer diagnostics API (case 3's `TLSActor` dependency comes after TLS is added) | Directly verify the 4 running/stopped/complex-graph cases, and add the TLS case after Phase 10 |
| **`InstrumentationPointsSpec.scala`** (1 case) | Protects the `GraphInterpreter.processPush(Connection)` signature instrumented by the OpenTelemetry Java Agent | Rust has no JVM bytecode instrumentation or runtime reflection; `fraktor-rs` observability uses `tracing` (`#1219`, `#1354`) | Replace with a test verifying that `tracing` spans/events are emitted at `GraphInterpreter` push/pull boundaries |

---

## 5. How to Run the Scripts and Unverified Items

### 5.1 How to Run the Scripts

Prepare a local checkout of the Apache Pekko repository (including tag `v2.0.0`). To fetch it automatically into `pekko/` at the repository root, run `bash tools/pekko-source/prepare_pekko_source.sh` (or clone elsewhere via `git clone https://github.com/apache/pekko.git <dest>`). Omitting `--pekko` defaults to `~/Sources/github.com/j5ik2o/pekko`, so pass `--pekko <dest>` explicitly when reproducing.

```sh
# 0. Prepare Pekko source (fetches into pekko/ at repo root)
bash tools/pekko-source/prepare_pekko_source.sh

# 1. List and summarize Spec nodes and cases (replace pekko with your checkout path if elsewhere)
uv run --with pyyaml python3 ledger/tools/stream_inventory.py specs --pekko pekko --ref v2.0.0 --json /tmp/stream_specs.json

# 2. Check the stream block of ledger/nodes.yaml (--dry-run)
uv run --with pyyaml python3 ledger/tools/stream_inventory.py draft-ledger --pekko pekko --ref v2.0.0 --ledger ledger/nodes.yaml --dry-run

# 3. Extract actor dependencies from stream/src/main and stream-typed/src/main
uv run --with pyyaml python3 ledger/tools/stream_inventory.py deps --pekko pekko --ref v2.0.0 --json /tmp/stream_deps.json
```

### 5.2 Unverified Items

1. **Runtime total of dynamically generated and inherited cases**: Cases generated by `for` / `.foreach` / helper functions, inherited from parent specs (3 files), or inherited as TestNG cases by the 24 `stream-tests-tck` files from `reactive-streams-tck:1.0.4` are not included in the static extraction count (3,044). Parser extensions are tracked in `#1846`, and per-rule counting for TCK 1.0.4 will be handled in the follow-up exclusion-request preparation issue.
2. **25 helper files and 3 fixtures**: The 25 files not matching `(Spec|Test|Tests|Suite)` are outside the node set. The 3 existing files `ScriptedTest.scala`, `StreamSpec.scala`, and `StreamTest.java` currently remain `kind: test` in the ledger and require human approval to reclassify as `kind: fixture` when porting begins.

---

## Appendix: All 300 Spec/Test Files (Pekko v2.0.0 / `9fbd2283b1`)

| # | Module | File (Pekko Relative Path) | Language | Lines | Static Cases | `ledger_scala_cases` | Notes (TCK / Flags) |
|---:|---|---|---|---:|---:|---|---|
| 1 | `stream-testkit` | `stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/ScriptedTest.scala` | scala | 263 | 0 | fail (0) | has_loop |
| 2 | `stream-testkit` | `stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/StreamSpec.scala` | scala | 74 | 0 | fail (0) | abstract/trait |
| 3 | `stream-testkit` | `stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/StreamTestKitSpec.scala` | scala | 210 | 22 | ok (22) |  |
| 4 | `stream-testkit` | `stream-testkit/src/test/scala/org/apache/pekko/stream/testkit/TestPublisherSubscriberSpec.scala` | scala | 86 | 3 | fail (0) |  |
| 5 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/CancelledSinkSubscriberTest.scala` | scala | 39 | 0 | fail (0) | TCK:PekkoSubscriberBlackboxVerification |
| 6 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/ConcatTest.scala` | scala | 28 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 7 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/EmptyPublisherTest.scala` | scala | 26 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 8 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/FanoutPublisherTest.scala` | scala | 35 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 9 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/FilePublisherTest.scala` | scala | 59 | 0 | fail (0) | TCK:PekkoPublisherVerification; has_loop |
| 10 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/FlatMapConcatDoubleSubscriberTest.scala` | scala | 40 | 0 | fail (0) | TCK:PekkoSubscriberBlackboxVerification |
| 11 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/FlatMapPrefixTest.scala` | scala | 31 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 12 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/FlattenTest.scala` | scala | 31 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 13 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/FoldSinkSubscriberTest.scala` | scala | 27 | 0 | fail (0) | TCK:PekkoSubscriberBlackboxVerification |
| 14 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/ForeachSinkSubscriberTest.scala` | scala | 30 | 0 | fail (0) | TCK:PekkoSubscriberBlackboxVerification; has_loop |
| 15 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/FusableProcessorTest.scala` | scala | 34 | 0 | fail (0) | TCK:PekkoIdentityProcessorVerification |
| 16 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/FuturePublisherTest.scala` | scala | 34 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 17 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/GroupByTest.scala` | scala | 38 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 18 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/InputStreamSourceTest.scala` | scala | 44 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 19 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/IterablePublisherTest.scala` | scala | 28 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 20 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/IterablePublisherViaJavaFlowPublisherTest.scala` | scala | 37 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 21 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/MapTest.scala` | scala | 29 | 0 | fail (0) | TCK:PekkoIdentityProcessorVerification |
| 22 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/MaybeSourceTest.scala` | scala | 30 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 23 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/PrefixAndTailTest.scala` | scala | 33 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 24 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/SingleElementSourceTest.scala` | scala | 28 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 25 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/SinkholeSubscriberTest.scala` | scala | 61 | 0 | fail (0) | TCK:SubscriberWhiteboxVerification |
| 26 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/SplitWhenTest.scala` | scala | 37 | 0 | fail (0) | TCK:PekkoPublisherVerification |
| 27 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/TransformProcessorTest.scala` | scala | 48 | 0 | fail (0) | TCK:PekkoIdentityProcessorVerification |
| 28 | `stream-tests-tck` | `stream-tests-tck/src/test/scala/org/apache/pekko/stream/tck/VirtualPublisherTest.scala` | scala | 43 | 0 | fail (0) | TCK:PekkoIdentityProcessorVerification |
| 29 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/StreamAttributeDocTest.java` | java | 73 | 1 | N/A (Java) | junit_java |
| 30 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/StreamTest.java` | java | 30 | 0 | N/A (Java) | abstract/trait; junit_java |
| 31 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/io/InputStreamSinkTest.java` | java | 53 | 1 | N/A (Java) | junit_java |
| 32 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/io/OutputStreamSinkTest.java` | java | 73 | 1 | N/A (Java) | junit_java |
| 33 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/io/OutputStreamSourceTest.java` | java | 67 | 1 | N/A (Java) | junit_java |
| 34 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/io/SinkAsJavaSourceTest.java` | java | 46 | 1 | N/A (Java) | junit_java |
| 35 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/AttributesTest.java` | java | 80 | 6 | N/A (Java) | junit_java |
| 36 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/FlowLogWithMarkerTest.java` | java | 33 | 0 | N/A (Java) | junit_java |
| 37 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/FlowTest.java` | java | 2256 | 98 | N/A (Java) | junit_java |
| 38 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/FlowThrottleTest.java` | java | 57 | 1 | N/A (Java) | junit_java |
| 39 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/FlowUnfoldAsyncTest.java` | java | 57 | 1 | N/A (Java) | junit_java |
| 40 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/FlowWithContextTest.java` | java | 207 | 4 | N/A (Java) | junit_java |
| 41 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/FlowWithContextThrottleTest.java` | java | 73 | 1 | N/A (Java) | junit_java |
| 42 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/FramingTest.java` | java | 41 | 1 | N/A (Java) | junit_java |
| 43 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/GraphDslTest.java` | java | 353 | 11 | N/A (Java) | junit_java |
| 44 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/JavaFlowSupportCompileTest.java` | java | 56 | 1 | N/A (Java) | junit_java |
| 45 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/JsonFramingTest.java` | java | 64 | 1 | N/A (Java) | junit_java |
| 46 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/KillSwitchTest.java` | java | 114 | 3 | N/A (Java) | junit_java |
| 47 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/LazyAndFutureFlowTest.java` | java | 73 | 3 | N/A (Java) | junit_java |
| 48 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/LazyAndFutureSourcesTest.java` | java | 109 | 6 | N/A (Java) | junit_java |
| 49 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/RetryFlowTest.java` | java | 285 | 4 | N/A (Java) | junit_java |
| 50 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/RunnableGraphTest.java` | java | 52 | 2 | N/A (Java) | junit_java |
| 51 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/SetupTest.java` | java | 83 | 3 | N/A (Java) | junit_java |
| 52 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/SinkTest.java` | java | 427 | 25 | N/A (Java) | junit_java |
| 53 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/SourceRunWithTest.java` | java | 44 | 0 | N/A (Java) | junit_java |
| 54 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/SourceTest.java` | java | 2355 | 127 | N/A (Java) | junit_java |
| 55 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/SourceUnfoldTest.java` | java | 29 | 0 | N/A (Java) | junit_java |
| 56 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/SourceWithContextTest.java` | java | 188 | 3 | N/A (Java) | junit_java |
| 57 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/SourceWithContextThrottleTest.java` | java | 53 | 1 | N/A (Java) | junit_java |
| 58 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/javadsl/TcpTest.java` | java | 236 | 3 | N/A (Java) | junit_java |
| 59 | `stream-tests` | `stream-tests/src/test/java/org/apache/pekko/stream/stage/StageTest.java` | java | 50 | 1 | N/A (Java) | junit_java |
| 60 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/ActorMaterializerSpec.scala` | scala | 187 | 8 | fail (0) |  |
| 61 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/DslConsistencySpec.scala` | scala | 172 | 2 | fail (0) | has_loop,interpolated_case |
| 62 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/DslFactoriesConsistencySpec.scala` | scala | 335 | 1 | fail (0) | has_loop,interpolated_case |
| 63 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/FusingSpec.scala` | scala | 541 | 24 | ok (24) | has_loop |
| 64 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/MaterializerWithAttributesSpec.scala` | scala | 115 | 3 | fail (0) |  |
| 65 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/SourceLocationAttributeSpec.scala` | scala | 31 | 1 | ok (1) |  |
| 66 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/StreamAttributeDocSpec.scala` | scala | 54 | 1 | ok (1) | has_loop |
| 67 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/StreamDispatcherSpec.scala` | scala | 43 | 2 | ok (2) |  |
| 68 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/SystemMaterializerSpec.scala` | scala | 56 | 2 | ok (2) |  |
| 69 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/FanoutPublisherBehaviorSpec.scala` | scala | 286 | 14 | ok (14) |  |
| 70 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/FixedBufferSpec.scala` | scala | 161 | 15 | fail (0) | has_loop,interpolated_heading |
| 71 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala` | scala | 461 | 17 | fail (0) |  |
| 72 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/LinearTraversalBuilderSpec.scala` | scala | 922 | 58 | fail (0) | pending_case |
| 73 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/ResizableMultiReaderRingBufferSpec.scala` | scala | 294 | 8 | fail (0) | has_loop |
| 74 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/SubInletOutletSpec.scala` | scala | 216 | 8 | fail (0) |  |
| 75 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/TimeoutsSpec.scala` | scala | 511 | 30 | fail (0) | has_loop |
| 76 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/TraversalBuilderSpec.scala` | scala | 650 | 43 | fail (0) |  |
| 77 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreterSpec.scala` | scala | 495 | 13 | ok (13) |  |
| 78 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/AsyncCallbackSpec.scala` | scala | 306 | 9 | ok (9) | has_loop |
| 79 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ChasingEventsSpec.scala` | scala | 133 | 3 | ok (3) |  |
| 80 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterFailureModesSpec.scala` | scala | 128 | 9 | fail (0) |  |
| 81 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala` | scala | 1205 | 31 | fail (0) | has_loop,interpolated_case |
| 82 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpec.scala` | scala | 433 | 14 | fail (0) | has_loop |
| 83 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/InstrumentationPointsSpec.scala` | scala | 44 | 1 | fail (0) |  |
| 84 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/InterpreterSpec.scala` | scala | 626 | 24 | fail (0) |  |
| 85 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/InterpreterStressSpec.scala` | scala | 137 | 5 | fail (0) |  |
| 86 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/InterpreterSupervisionSpec.scala` | scala | 197 | 9 | fail (0) |  |
| 87 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/KeepGoingStageSpec.scala` | scala | 220 | 4 | ok (4) | has_loop |
| 88 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/LifecycleInterpreterSpec.scala` | scala | 266 | 13 | fail (0) |  |
| 89 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/impl/io/TLSUtilsSpec.scala` | scala | 117 | 5 | ok (5) |  |
| 90 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/ByteStringParserSpec.scala` | scala | 173 | 5 | fail (0) |  |
| 91 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/FileSinkSpec.scala` | scala | 250 | 10 | ok (10) |  |
| 92 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/FileSourceSpec.scala` | scala | 321 | 12 | fail (0) | has_loop,interpolated_case |
| 93 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSinkSpec.scala` | scala | 287 | 20 | ok (20) | has_loop |
| 94 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala` | scala | 171 | 9 | ok (9) |  |
| 95 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSinkSpec.scala` | scala | 156 | 8 | ok (8) |  |
| 96 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/OutputStreamSourceSpec.scala` | scala | 228 | 10 | ok (10) | has_loop |
| 97 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/TcpSpec.scala` | scala | 1007 | 28 | fail (0) | has_loop |
| 98 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageCancellationSpec.scala` | scala | 331 | 3 | fail (0) | has_loop,interpolated_case |
| 99 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageEdgeCasesSpec.scala` | scala | 340 | 14 | ok (14) | has_loop |
| 100 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageIsolatedSpec.scala` | scala | 1176 | 36 | fail (0) | has_loop,interpolated_case |
| 101 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsSpec.scala` | scala | 659 | 8 | fail (0) | has_loop,interpolated_case |
| 102 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsTransportBackpressureSpec.scala` | scala | 149 | 1 | fail (0) | has_loop,interpolated_case |
| 103 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsTransportOutputCancelSpec.scala` | scala | 541 | 16 | fail (0) | has_loop,interpolated_case |
| 104 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/CoderSpec.scala` | scala | 213 | 18 | fail (0) | abstract/trait; has_loop,interpolated_heading |
| 105 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/CompressionWithoutZstdSpec.scala` | scala | 91 | 1 | fail (0) |  |
| 106 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/DeflateAutoFlushSpec.scala` | scala | 30 | 0 | fail (0) |  |
| 107 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/DeflateSpec.scala` | scala | 45 | 1 | ok (1) |  |
| 108 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/GzipAutoFlushSpec.scala` | scala | 30 | 0 | fail (0) |  |
| 109 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/GzipSpec.scala` | scala | 60 | 5 | ok (5) |  |
| 110 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/GzipWithCustomCompressionLevelSpec.scala` | scala | 53 | 4 | ok (4) |  |
| 111 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/ZstdAutoFlushSpec.scala` | scala | 31 | 0 | fail (0) |  |
| 112 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/ZstdSpec.scala` | scala | 374 | 24 | ok (24) | has_loop |
| 113 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ActorRefBackpressureSinkSpec.scala` | scala | 263 | 10 | ok (10) | has_loop |
| 114 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ActorRefBackpressureSourceSpec.scala` | scala | 158 | 5 | ok (5) | has_loop |
| 115 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ActorRefSinkSpec.scala` | scala | 69 | 3 | ok (3) |  |
| 116 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ActorRefSourceSpec.scala` | scala | 318 | 18 | ok (18) | has_loop |
| 117 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/AggregateWithBoundarySpec.scala` | scala | 401 | 12 | fail (0) |  |
| 118 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/AttributesSpec.scala` | scala | 766 | 33 | fail (0) |  |
| 119 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BidiFlowSpec.scala` | scala | 178 | 10 | ok (10) |  |
| 120 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/BoundedSourceQueueSpec.scala` | scala | 245 | 12 | fail (0) | has_loop |
| 121 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/CancellationStrategySpec.scala` | scala | 287 | 11 | fail (0) |  |
| 122 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/CollectionSinkSpec.scala` | scala | 71 | 5 | fail (0) |  |
| 123 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/CompressionSpec.scala` | scala | 61 | 3 | ok (3) |  |
| 124 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/CoupledTerminationFlowSpec.scala` | scala | 279 | 5 | fail (0) | has_loop,interpolated_case |
| 125 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/EagerFutureSinkSpec.scala` | scala | 193 | 15 | ok (15) | has_loop |
| 126 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FailedSourceSpec.scala` | scala | 40 | 1 | ok (1) |  |
| 127 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowAlsoToAllSpec.scala` | scala | 46 | 2 | ok (2) |  |
| 128 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowAlsoToSpec.scala` | scala | 288 | 11 | ok (11) |  |
| 129 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowAppendSpec.scala` | scala | 69 | 4 | fail (0) | has_loop |
| 130 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowAskSpec.scala` | scala | 270 | 11 | fail (0) | has_loop |
| 131 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowBatchSpec.scala` | scala | 399 | 16 | ok (16) | has_loop |
| 132 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowBatchWeightedSpec.scala` | scala | 54 | 1 | ok (1) |  |
| 133 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowBufferSpec.scala` | scala | 241 | 9 | fail (0) | has_loop,interpolated_case |
| 134 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectFirstSpec.scala` | scala | 85 | 5 | ok (5) |  |
| 135 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectSpec.scala` | scala | 58 | 2 | ok (2) | has_loop |
| 136 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectTypeSpec.scala` | scala | 53 | 2 | ok (2) |  |
| 137 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCollectWhileSpec.scala` | scala | 93 | 5 | ok (5) |  |
| 138 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowCompileSpec.scala` | scala | 133 | 16 | fail (0) |  |
| 139 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllLazySpec.scala` | scala | 112 | 6 | ok (6) | has_loop |
| 140 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatAllSpec.scala` | scala | 231 | 9 | ok (9) | has_loop |
| 141 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConcatSpec.scala` | scala | 604 | 39 | fail (0) | has_loop |
| 142 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowConflateSpec.scala` | scala | 299 | 11 | ok (11) | has_loop |
| 143 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDelaySpec.scala` | scala | 479 | 26 | ok (26) | has_loop |
| 144 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDetacherSpec.scala` | scala | 52 | 3 | ok (3) |  |
| 145 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDispatcherSpec.scala` | scala | 49 | 2 | fail (0) | has_loop |
| 146 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDoOnCancelSpec.scala` | scala | 118 | 5 | ok (5) |  |
| 147 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDoOnFirstSpec.scala` | scala | 126 | 7 | ok (7) |  |
| 148 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropRepeatedSpec.scala` | scala | 79 | 4 | ok (4) |  |
| 149 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropSpec.scala` | scala | 50 | 2 | ok (2) | has_loop |
| 150 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropWhileSpec.scala` | scala | 60 | 4 | ok (4) |  |
| 151 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowDropWithinSpec.scala` | scala | 66 | 2 | ok (2) | has_loop |
| 152 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowExpandSpec.scala` | scala | 352 | 16 | ok (16) | has_loop |
| 153 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowExtrapolateSpec.scala` | scala | 283 | 11 | ok (11) | has_loop |
| 154 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFilterSpec.scala` | scala | 112 | 6 | ok (6) | has_loop |
| 155 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapConcatParallelismSpec.scala` | scala | 266 | 9 | fail (0) | has_loop,interpolated_case |
| 156 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlatMapPrefixSpec.scala` | scala | 749 | 35 | fail (0) | interpolated_heading |
| 157 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFlattenMergeSpec.scala` | scala | 457 | 26 | fail (0) | has_loop,interpolated_case |
| 158 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFoldAsyncSpec.scala` | scala | 332 | 21 | ok (21) |  |
| 159 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFoldSpec.scala` | scala | 95 | 10 | ok (10) |  |
| 160 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFoldWhileSpec.scala` | scala | 46 | 3 | ok (3) |  |
| 161 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowForeachSpec.scala` | scala | 67 | 4 | ok (4) | has_loop |
| 162 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFromFutureSpec.scala` | scala | 112 | 7 | ok (7) |  |
| 163 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowFutureFlowSpec.scala` | scala | 538 | 24 | fail (0) | interpolated_heading |
| 164 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupBySpec.scala` | scala | 729 | 23 | ok (23) | has_loop |
| 165 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedAdjacentByWeightedSpec.scala` | scala | 187 | 14 | ok (14) |  |
| 166 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedSpec.scala` | scala | 51 | 2 | ok (2) | has_loop |
| 167 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedWeightedSpec.scala` | scala | 114 | 9 | ok (9) |  |
| 168 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowGroupedWithinSpec.scala` | scala | 466 | 20 | fail (0) | has_loop |
| 169 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowIdleInjectSpec.scala` | scala | 208 | 11 | ok (11) | has_loop |
| 170 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowInitialDelaySpec.scala` | scala | 58 | 3 | ok (3) |  |
| 171 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowInterleaveAllSpec.scala` | scala | 127 | 7 | fail (0) | has_loop |
| 172 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowInterleaveSpec.scala` | scala | 267 | 14 | fail (0) | has_loop |
| 173 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowIntersperseSpec.scala` | scala | 83 | 8 | ok (8) |  |
| 174 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowIteratorSpec.scala` | scala | 193 | 10 | fail (0) |  |
| 175 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowJoinSpec.scala` | scala | 166 | 6 | ok (6) |  |
| 176 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowKillSwitchSpec.scala` | scala | 320 | 18 | ok (18) |  |
| 177 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowLimitSpec.scala` | scala | 74 | 5 | ok (5) |  |
| 178 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowLimitWeightedSpec.scala` | scala | 75 | 5 | ok (5) |  |
| 179 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowLogSpec.scala` | scala | 192 | 10 | fail (0) |  |
| 180 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowLogWithMarkerSpec.scala` | scala | 211 | 10 | fail (0) |  |
| 181 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapAsyncPartitionedSpec.scala` | scala | 677 | 24 | fail (0) | has_loop,interpolated_case |
| 182 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapAsyncSpec.scala` | scala | 604 | 30 | ok (30) | has_loop |
| 183 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapAsyncUnorderedSpec.scala` | scala | 433 | 22 | ok (22) | has_loop |
| 184 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapConcatSpec.scala` | scala | 88 | 5 | ok (5) | has_loop |
| 185 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapErrorSpec.scala` | scala | 82 | 5 | ok (5) |  |
| 186 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapSpec.scala` | scala | 58 | 2 | ok (2) | has_loop |
| 187 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMapWithResourceSpec.scala` | scala | 634 | 23 | ok (23) | has_loop |
| 188 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMergeAllSpec.scala` | scala | 67 | 4 | ok (4) |  |
| 189 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMergeSpec.scala` | scala | 217 | 12 | fail (0) | has_loop |
| 190 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMonitorSpec.scala` | scala | 91 | 7 | ok (7) |  |
| 191 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowOnCompleteSpec.scala` | scala | 106 | 5 | ok (5) | has_loop |
| 192 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowOnErrorCompleteSpec.scala` | scala | 99 | 5 | ok (5) |  |
| 193 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowOnErrorContinueSpec.scala` | scala | 99 | 5 | ok (5) |  |
| 194 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowOrElseSpec.scala` | scala | 173 | 12 | fail (0) | has_loop |
| 195 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowPrefixAndTailSpec.scala` | scala | 293 | 16 | ok (16) |  |
| 196 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowPrependSpec.scala` | scala | 50 | 2 | fail (0) | has_loop |
| 197 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowPublisherSinkSpec.scala` | scala | 44 | 2 | ok (2) |  |
| 198 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverSpec.scala` | scala | 82 | 5 | ok (5) |  |
| 199 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowRecoverWithSpec.scala` | scala | 714 | 42 | ok (42) |  |
| 200 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowReduceSpec.scala` | scala | 103 | 12 | ok (12) |  |
| 201 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowScanAsyncSpec.scala` | scala | 288 | 19 | fail (0) |  |
| 202 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowScanSpec.scala` | scala | 101 | 8 | ok (8) |  |
| 203 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSectionSpec.scala` | scala | 108 | 5 | fail (0) | has_loop |
| 204 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSlidingSpec.scala` | scala | 84 | 4 | ok (4) |  |
| 205 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSpec.scala` | scala | 669 | 37 | fail (0) | has_loop,interpolated_case |
| 206 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitAfterSpec.scala` | scala | 316 | 11 | ok (11) |  |
| 207 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSplitWhenSpec.scala` | scala | 399 | 13 | ok (13) |  |
| 208 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapConcatSpec.scala` | scala | 135 | 4 | ok (4) | has_loop |
| 209 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowStatefulMapSpec.scala` | scala | 553 | 24 | ok (24) |  |
| 210 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSupervisionSpec.scala` | scala | 70 | 5 | ok (5) |  |
| 211 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowSwitchSpec.scala` | scala | 299 | 16 | ok (16) | has_loop |
| 212 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeSpec.scala` | scala | 60 | 3 | ok (3) | has_loop |
| 213 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeWhileSpec.scala` | scala | 66 | 5 | ok (5) |  |
| 214 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowTakeWithinSpec.scala` | scala | 70 | 2 | ok (2) | has_loop |
| 215 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowThrottleSpec.scala` | scala | 473 | 28 | ok (28) | has_loop |
| 216 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWatchSpec.scala` | scala | 88 | 3 | fail (0) |  |
| 217 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWatchTerminationSpec.scala` | scala | 89 | 6 | ok (6) |  |
| 218 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWireTapSpec.scala` | scala | 62 | 4 | ok (4) | has_loop |
| 219 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextLogSpec.scala` | scala | 121 | 6 | fail (0) |  |
| 220 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextSpec.scala` | scala | 300 | 11 | ok (11) | has_loop |
| 221 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowWithContextThrottleSpec.scala` | scala | 217 | 10 | fail (0) |  |
| 222 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowZipAllSpec.scala` | scala | 109 | 3 | fail (0) |  |
| 223 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowZipSpec.scala` | scala | 102 | 6 | fail (0) | has_loop |
| 224 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowZipWithIndexSpec.scala` | scala | 101 | 3 | ok (3) | has_loop |
| 225 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowZipWithSpec.scala` | scala | 162 | 11 | ok (11) | has_loop |
| 226 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ForComprehensionsCompileSpec.scala` | scala | 118 | 7 | ok (7) | has_loop |
| 227 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FramingSpec.scala` | scala | 445 | 16 | ok (16) | has_loop |
| 228 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FromMaterializationSpec.scala` | scala | 322 | 27 | fail (0) |  |
| 229 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphBackedFlowSpec.scala` | scala | 362 | 15 | fail (0) |  |
| 230 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphBalanceSpec.scala` | scala | 398 | 13 | ok (13) |  |
| 231 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphBroadcastSpec.scala` | scala | 351 | 13 | ok (13) |  |
| 232 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphConcatSpec.scala` | scala | 165 | 7 | fail (0) | has_loop |
| 233 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphDSLCompileSpec.scala` | scala | 439 | 19 | fail (0) | has_loop |
| 234 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMatValueSpec.scala` | scala | 298 | 17 | ok (17) |  |
| 235 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMergeLatestSpec.scala` | scala | 167 | 4 | fail (0) |  |
| 236 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMergePreferredSpec.scala` | scala | 123 | 4 | ok (4) |  |
| 237 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMergePrioritizedNSpec.scala` | scala | 189 | 5 | ok (5) | has_loop |
| 238 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMergePrioritizedSpec.scala` | scala | 170 | 4 | ok (4) | has_loop |
| 239 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMergeSequenceSpec.scala` | scala | 96 | 6 | fail (0) | has_loop |
| 240 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMergeSortedSpec.scala` | scala | 62 | 1 | ok (1) |  |
| 241 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphMergeSpec.scala` | scala | 211 | 8 | fail (0) | has_loop |
| 242 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphOpsIntegrationSpec.scala` | scala | 272 | 8 | ok (8) | has_loop |
| 243 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphPartialSpec.scala` | scala | 134 | 4 | ok (4) |  |
| 244 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphPartitionSpec.scala` | scala | 397 | 15 | fail (0) |  |
| 245 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphStageTimersSpec.scala` | scala | 243 | 6 | ok (6) |  |
| 246 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphUnzipSpec.scala` | scala | 216 | 7 | ok (7) |  |
| 247 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphUnzipWithSpec.scala` | scala | 377 | 9 | ok (9) |  |
| 248 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphWireTapSpec.scala` | scala | 68 | 4 | ok (4) |  |
| 249 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipLatestSpec.scala` | scala | 309 | 14 | ok (14) | has_loop |
| 250 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipLatestWithSpec.scala` | scala | 327 | 10 | ok (10) |  |
| 251 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipNSpec.scala` | scala | 243 | 10 | fail (0) |  |
| 252 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipSpec.scala` | scala | 243 | 10 | fail (0) |  |
| 253 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipWithNSpec.scala` | scala | 219 | 12 | ok (12) | has_loop |
| 254 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/GraphZipWithSpec.scala` | scala | 228 | 8 | ok (8) |  |
| 255 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HeadSinkSpec.scala` | scala | 116 | 9 | ok (9) |  |
| 256 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HubSpec.scala` | scala | 1092 | 55 | ok (55) | has_loop |
| 257 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/JsonFramingSpec.scala` | scala | 600 | 37 | fail (0) | has_loop |
| 258 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LastSinkSpec.scala` | scala | 79 | 6 | ok (6) |  |
| 259 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LazyFlowSpec.scala` | scala | 275 | 15 | ok (15) |  |
| 260 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LazySinkSpec.scala` | scala | 49 | 1 | ok (1) |  |
| 261 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/LazySourceSpec.scala` | scala | 454 | 33 | ok (33) |  |
| 262 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/MaybeSourceSpec.scala` | scala | 122 | 7 | ok (7) |  |
| 263 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/NeverSourceSpec.scala` | scala | 42 | 1 | ok (1) |  |
| 264 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/PublisherSinkSpec.scala` | scala | 65 | 3 | ok (3) |  |
| 265 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/QueueSinkSpec.scala` | scala | 242 | 16 | ok (16) | has_loop |
| 266 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/QueueSourceSpec.scala` | scala | 404 | 30 | fail (0) | has_loop |
| 267 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/RestartSpec.scala` | scala | 1029 | 36 | fail (0) | has_loop |
| 268 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/RetryFlowSpec.scala` | scala | 591 | 27 | fail (0) |  |
| 269 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/ReverseArrowSpec.scala` | scala | 261 | 19 | fail (0) |  |
| 270 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/RunnableGraphSpec.scala` | scala | 48 | 3 | ok (3) |  |
| 271 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SeqSinkSpec.scala` | scala | 53 | 3 | ok (3) |  |
| 272 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkAsJavaStreamSpec.scala` | scala | 81 | 7 | ok (7) |  |
| 273 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkFoldSpec.scala` | scala | 35 | 1 | ok (1) |  |
| 274 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkForeachAsyncSpec.scala` | scala | 268 | 7 | ok (7) | has_loop |
| 275 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SinkSpec.scala` | scala | 566 | 46 | fail (0) | has_loop |
| 276 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SourceFromPublisherSpec.scala` | scala | 38 | 1 | fail (0) |  |
| 277 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SourceSinkSpec.scala` | scala | 87 | 6 | ok (6) |  |
| 278 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SourceSpec.scala` | scala | 955 | 75 | ok (75) | has_loop |
| 279 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SourceWithContextSpec.scala` | scala | 370 | 18 | ok (18) | has_loop |
| 280 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/StageActorRefSpec.scala` | scala | 371 | 11 | fail (0) |  |
| 281 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/StreamConvertersSpec.scala` | scala | 384 | 25 | ok (25) |  |
| 282 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/StreamRefsSpec.scala` | scala | 699 | 27 | fail (0) | has_loop |
| 283 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SubscriberSinkSpec.scala` | scala | 37 | 1 | ok (1) |  |
| 284 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SubscriberSourceSpec.scala` | scala | 37 | 1 | ok (1) |  |
| 285 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/SubstreamSubscriptionTimeoutSpec.scala` | scala | 132 | 3 | ok (3) |  |
| 286 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/TakeLastSinkSpec.scala` | scala | 108 | 6 | ok (6) | has_loop |
| 287 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/TickSourceSpec.scala` | scala | 143 | 8 | ok (8) |  |
| 288 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/TlsEngineSelectionSpec.scala` | scala | 37 | 2 | fail (0) |  |
| 289 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/UnfoldResourceAsyncSourceSpec.scala` | scala | 464 | 21 | ok (21) | has_loop |
| 290 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/UnfoldResourceSourceSpec.scala` | scala | 297 | 11 | ok (11) | has_loop |
| 291 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/WithContextUsageSpec.scala` | scala | 225 | 5 | ok (5) |  |
| 292 | `stream-tests` | `stream-tests/src/test/scala/org/apache/pekko/stream/snapshot/MaterializerStateSpec.scala` | scala | 144 | 5 | ok (5) |  |
| 293 | `stream-typed-tests` | `stream-typed-tests/src/test/scala/org/apache/pekko/stream/MapAsyncPartitionedSpec.scala` | scala | 521 | 22 | fail (0) | has_loop |
| 294 | `stream-typed` | `stream-typed/src/test/java/docs/javadsl/ActorFlowCompileTest.java` | java | 148 | 0 | N/A (Java) | junit_java |
| 295 | `stream-typed` | `stream-typed/src/test/java/org/apache/pekko/stream/typed/javadsl/ActorSourceSinkCompileTest.java` | java | 126 | 0 | N/A (Java) | junit_java |
| 296 | `stream-typed` | `stream-typed/src/test/java/org/apache/pekko/stream/typed/javadsl/CustomGuardianAndMaterializerTest.java` | java | 86 | 3 | N/A (Java) | junit_java |
| 297 | `stream-typed` | `stream-typed/src/test/scala/docs/scaladsl/ActorFlowSpec.scala` | scala | 212 | 9 | fail (0) |  |
| 298 | `stream-typed` | `stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/ActorSourceSinkSpec.scala` | scala | 177 | 6 | fail (0) |  |
| 299 | `stream-typed` | `stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/MaterializerForTypedSpec.scala` | scala | 80 | 4 | fail (0) |  |
| 300 | `stream-typed` | `stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/PubSubSpec.scala` | scala | 72 | 2 | fail (0) |  |
