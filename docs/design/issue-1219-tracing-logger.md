# #1219 Connect the slf4j-equivalent logger to tracing

English | [日本語](./issue-1219-tracing-logger.ja.md)

This document designs the port of Pekko v2.0.0 `pekko-slf4j` (`Slf4jLogger` and `Slf4jLoggingFilter`) as a logger connected to Rust `tracing`. Upstream sources are `slf4j/src/main/scala/org/apache/pekko/event/slf4j/Slf4jLogger.scala`, `Slf4jLoggerSpec.scala` (14 cases), and `Slf4jLoggingFilterSpec.scala` (4 cases).

## Decisions

- The kernel only emits `LogEvent` and depends on neither `tracing` nor `log`. The port crate does not depend on them either.
- `TracingLogger`, which receives events and forwards them to `tracing`, lives in `crates/actor/bundle/src/adaptor/tracing_logger.rs` behind the optional `tracing` feature. Adaptor crates may depend only on port (#930), whereas a logger uses kernel actors and `LogEvent`, so it belongs in the bundle's adaptor module just like `StandardOutLogger` (#304). The `tracing` callsites it makes at run time need the locks of the standard library and none of the kernel's types, so they live in `crates/actor/adaptor-std/src/tracing_callsites.rs` behind that crate's `tracing` feature (#2535). No new crate is added.
- The only added dependency is `tracing-core` 0.1.36 (MIT). Using `tracing-core` rather than `tracing` lets us register runtime-constructed metadata through `tracing_core::callsite` and dispatch via `Event::dispatch`. Both share the same dispatcher, so user subscribers such as `tracing-subscriber` receive events directly. Version 0.1.36 is the first release with `FieldSet::value_set_all` for runtime-sized field lists.

## Mapping

| Upstream (`Slf4jLogger`) | `TracingLogger` |
|:---|:---|
| Emits `Error`, `Warning`, `Info`, `Debug` via `error`, `warn`, `info`, `debug` | Emits one `tracing` event with the matching `Level` |
| SLF4J logger name is the `logClass` name, or `logSource` for string sources (`Logger.apply`) | `target` is the emitting actor's type name (`ActorLogClass::type_name`), falling back to log source |
| Message body | `message` field |
| Marker (SLF4J `Marker`) | `marker` field containing the marker name |
| Cause (`Throwable`) | `cause` field formatted as `<name>: <message>`, or `<name>` alone when empty; `Error.NoCause` itself is omitted, and a cause that is only called `NoCause` is not |
| MDC `pekkoSource`, `sourceActorSystem`, `pekkoAddress` | Fields with the same names; `pekkoAddress` is the root path address (`pekko://<system>`) matching upstream `provider.addressString` |
| MDC `sourceThread`, `pekkoTimestamp` | Not emitted yet; will be added in a follow-up PR once the #304 wall clock and thread-name ports land on `main` |
| MDC `pekkoUid` | Emits the system UID (`ActorSystem::uid`, #1238) |
| Copies marker properties into MDC | Emits each `LogMarker::properties` entry as a field using the same formatting as diagnostic context; inserted first as in upstream so later fields of the same name override (#1354) |
| Copies event MDC entries via `String.valueOf` | Emits one field per entry. String values (`String`, `&'static str`, and `Some` of `Option<String>` or `Option<&'static str>`) use the string directly; `None` of those two `Option` types emits `null` matching upstream `null`; all other values use `Debug`. Because `MdcValue` erases the value type, only those two `Option` types are distinguished, while other options such as `Option<i32>` format with `Debug` (`None`, `Some(3)`). The rule is the `Display` of `MdcValue`, which `StdOutLogger` and the typed testkit's `LoggingEvent` write as well (#3996). Inserted last as in upstream so matching keys override `pekkoSource` and similar fields |
| Replies `LoggerInitialized` to `InitializeLogger` and logs `Slf4jLogger started` | Same behavior, logging `TracingLogger started` |
| `RequiresMessageQueue[LoggerMessageQueueSemantics]` | Requests `MailboxSemantics::Logger` from `mailbox_requirement` |
| `receive` is a partial function; other messages go to `unhandled` | Passes other messages to `ActorContext::unhandled`, except a `LoggerInitialized` sent by self is silently ignored because `start_default_loggers` sends `InitializeLogger` with the logger itself as sender (upstream asks from a temporary actor) |

If an MDC entry is named `message`, `marker`, or `cause`, it produces a second field with that name. SLF4J separates MDC from the message body and marker, whereas `tracing` puts all fields in one namespace.

## Runtime metadata and bounds

A `tracing` event requires metadata with `&'static str` target and field names (`tracing_core::Event::dispatch` and `FieldSet::new`). Macros generate these at compile time, while logger names and MDC keys vary per event.

When `TracingLogger` first sees a `(level, target, field_names)` shape, it allocates metadata, leaks it, registers the callsite with `tracing`, and caches it in a table. Subsequent events with the same shape reuse that callsite. Because subscriber `register_callsite` and `enabled` can filter on `target`, target-based filters such as `EnvFilter` work as expected.

The table is capped at 1024 shapes, and each shape's combined target and field-name bytes are capped at 1024 bytes (`MAX_SHAPE_BYTES`). Because user code controls both actor/source names and MDC keys, bounding both shape count and per-shape byte length caps leaked name bytes at 1 MiB (plus per-shape callsite and field-name slices) even under unbounded keys or sources. Any shape exceeding 1024 bytes or arriving after the 1024-shape cap is emitted without leaking through one fallback callsite per level. The fallback uses the fixed target `fraktor_actor::adaptor::tracing_logger` and three fields: `message`, `logger` (the original logger name), and `attributes` (remaining fields joined as `name=value`). Because the fallback target differs from the original logger name, target-filtering subscribers (such as `EnvFilter` with `myapp=info`) drop fallback events unless `fraktor_actor::adaptor::tracing_logger` is also allowed. The cap and growth behavior are documented on `TracingLogger` and `MAX_CALLSITES`.

## Dependency direction check

Added a rule to `scripts/check_crate_dependencies.py` (#930) forbidding `port`, `kernel`, and kernel test crates (`kernel-source-tests`, `kernel-test-host`) from declaring `log`, `tracing`, `tracing-core`, `tracing-log`, or `tracing-subscriber` in normal, dev, or build dependencies. Bundle and adaptor crates may use them. Positive and negative tests were added to `scripts/check_crate_dependencies_test.py`; removing the rule fails 31 subtests.

## Tests

- `crates/actor/bundle/tests/slf4j_logger_spec.rs`: starts `TracingLogger` as the system logger and checks the level, target, and fields captured by the global subscriber, matching upstream logback checks (`logger=`, `%X{...}`, `msg=`, `marker=`).
- `crates/actor/bundle/tests/tracing_logger_callsite_limit_test.rs`: emits 1100 events with distinct MDC keys and verifies that leaking stops at 1024 shapes while the rest use the fallback shape (`logger` and `attributes`). Placed in a separate binary so filling the table does not alter event shapes in other tests.
- `crates/actor/bundle/tests/tracing_logger_test.rs`: two non-upstream checks verifying that non-log messages and `LoggerInitialized` from other senders become `UnhandledMessage` while self-sent `LoggerInitialized` does not, and that `&'static str` MDC values emit unquoted strings.
- `crates/actor/adaptor-std/src/tracing_callsites/runtime_callsite_test.rs`: verifies that 8 threads requesting the same shape concurrently create one callsite and one table entry, different levels or field orders produce distinct entries, and shapes over 1024 bytes are not cached.
- All integration tests declare `required-features = ["tracing"]`. CI `check` runs tests and clippy with `--features tracing`.
- Local negative controls: omitting MDC fails "put custom MDC values when specified", removing the cap fails the limit test with `1100 shapes were leaked`, skipping `unhandled` times out the unhandled test, passing self `LoggerInitialized` to `unhandled` fails with count 2, and omitting `&'static str` handling fails the MDC test with `"alice"`.

## Ledger

Disposition of the 14 cases in `Slf4jLoggerSpec.scala` (line numbers from upstream).

| Case | Line | Status |
|:---|:---|:---|
| log info with marker | 134 | Ported |
| support null marker | 194 | Ported; null marker maps to an event without a marker |
| include actorSystem name in sourceActorSystem | 252 | Ported |
| log error with stackTrace | 105 | Test exists but counted unported; waits for `sourceThread` (#304; `pekkoUid` verified in #1238); stack lines follow (b) below |
| log info with parameters | 121 | Test exists but counted unported; waits for `sourceThread` (#304) |
| put custom MDC values when specified | 179 | Test exists but counted unported; waits for `sourceThread` (#304) |
| log info with marker and properties | 143 | Ported (#1354) |
| log info with slf4j marker | 154 | Unported; planned per (a) below |
| log info with slf4j marker and MDC | 164 | Unported; planned per (a) below |
| Support null values in custom MDC | 202 | Test exists but counted unported; null maps to `None` checking `ticketDesc=null`; waits for `sourceThread` (#304) |
| `Logging(system, String)`, `Logging(eventStream, String)`, `Logging(system, class)`, `Logging(eventStream, class)` (4 cases) | 216, 225, 234, 243 | Unported; kernel lacks `LogSource` derivation; handled in a follow-up PR after #1219 |

The four cases waiting on `sourceThread` are listed as `deferred` in `tests_not_counted` and stay uncounted until the #1219 difference row closes.

### Items to port without exclusion (decided 2026-12-06)

Following the owner's policy (port anything that can be faithfully reproduced in Rust without asking) and exclusion rule (exclude only when the goal is still met, otherwise provide an alternative), the following two items stay in scope.

**(a) Two SLF4J Marker cases** (line 154 "log info with slf4j marker", line 164 "log info with slf4j marker and MDC")

- Goal: users can attach markers with child markers to logs, and outputs distinguish them.
- Plan: add child markers to fraktor's marker type corresponding to `LogMarker` (names and properties added in #1354). `TracingLogger` formats the marker tree in the `marker` field as `SLF [ ADDED ]`. Port lines 154 and 164 (`marker=[SLF [ ADDED ]]` and MDC).

**(b) Stack trace lines in line 105 "log error with stackTrace"** (line 118)

- Goal: users can see where a cause originated.
- Plan: on `std`, capture the origin with `std::backtrace::Backtrace`. Add a port hook for attaching backtraces to error causes and fill it in the `std` adaptor without pulling it into the `no_std` kernel. `TracingLogger` appends the backtrace after `cause` to satisfy line 118.
- Document the `no_std` unavailability as an environment difference in the PR body and `docs/pekko-differences.md`.

## Pre-emission filtering (PR2)

Upstream `LoggingAdapter` queries `LoggingFilter` (`isDebugEnabled`, etc.) before constructing an event. Which filter is queried depends on how the adapter was created (`Logging.scala:583-715`).

| Upstream | fraktor | Filter queried |
|:---|:---|:---|
| `Logging(bus, logSource)` (`new BusLogging(bus, ...)`) | `LogPublisher::new(&EventStream, ...)` | `DefaultLoggingFilter` reading that event stream's level |
| `Logging.withMarker(bus, logSource)` | `LogMarkerAdapter::new(EventStream, ...)` | Same, via marker-aware queries (`*_with_marker`) |
| `Logging(actor)`, `ActorLogging`, `DiagnosticActorLogging` | `LogPublisher` of an actor created with `Props::diagnostic` | System filter (`pekko.logging-filter`) |

- `LoggingFilter` combines upstream `LoggingFilter` and `LoggingFilterWithMarker` into one trait. Because Rust lacks method overloading, marker-aware methods use the `*_with_marker` suffix and default to the non-marker method (matching upstream). Where upstream passes the source class, fraktor passes the actor type (`ActorLogClass`) for actor-bound publishers or `None` for event-stream publishers, along with the source string, matching what `TracingLogger` uses to pick `target`.
- `DefaultLoggingFilter` reads the event stream's level on every query (`() => eventStream.logLevel`). Changing the level via `set_log_level` immediately updates answers. The system's event stream initializes to `pekko.loglevel` (default `INFO`, #1584). A standalone `EventStream::new` starts without a level and blocks everything until set, matching upstream `LoggingBus`'s initial `OffLevel` (#1616).
- The system filter is provided via `LoggingFilterSetup`. At startup, the system builds the filter from its own event stream (upstream `ActorSystemImpl.logFilter`), defaulting to `DefaultLoggingFilter`. If a user filter retains the passed event stream, a reference cycle forms (`setup -> filter -> event stream`), so at shutdown (when stopping default loggers) the filter is extracted from `setup` and dropped outside the lock. The system builds the filter after its event stream and before its scheduler and its first actor, as upstream does (`ActorSystem.scala:984-998`). The factory can publish and subscribe. It cannot call `start_unsubscriber`, because the system has no guardian yet: the call panics and the system does not start, as upstream throws there. A configured logger can start the unsubscriber, and startup then reuses the installed one (upstream `startUnsubscriber` is also idempotent). The default dead-letter listener is later watched through normal subscription, and when event-stream debug is enabled, that watch runs after publishing `watching` debug. Startup drains while publishing debug like `ActorSystem::run_until_idle`, leaving no watch or debug pending until the next drive (`actor_system/logger_start_tests.rs`).
- Added `is_enabled`, `is_error_enabled`, `is_warning_enabled`, `is_info_enabled`, and `is_debug_enabled` to `LogPublisher` (matching `LoggingAdapter`). `log` and `error` return without formatting the message when the level is disabled.
- Tests in `crates/actor/bundle/tests/logging_filter_test.rs` cover 9 cases: filtering by event-stream level, live level updates, system stream starting at configured level, `OFF` queries and streams set to `OFF` blocking everything (upstream `LoggingAdapter.isEnabled` and `OffLevel`, #1627 `LogLevel::Off`), standalone streams blocking everything before a level is set (#1616), marker filtering, actor logs querying the system filter while event-stream logs do not, dropping a filter that holds the event stream at shutdown with a `Drop` impl touching the event stream, and startup failing when the factory calls `start_unsubscriber`. The `Drop` case failed before extraction was added. Removing `log` filtering fails 3 cases, removing system-filter wiring to actors fails 1 case, and removing marker filtering fails 1 case.
- MBT exempt #1219: filtering is a stateless level comparison and user predicate. Level updates are already modeled by the event-stream subscription spec.

## PR breakdown

| PR | Scope | Issue |
|:---|:---|:---|
| 1 (#1374, merged) | Design, `TracingLogger`, runtime callsite table, #930 rule, `Slf4jLoggerSpec` cases not requiring timestamp or thread | Refs #1219 |
| 2 (this PR) | Port `LoggingFilter`, `DefaultLoggingFilter`, `LoggingFilterSetup` into kernel; pre-emission filtering in `LogPublisher` and `LogMarkerAdapter` (section above) | Refs #1219 |
| 3 | `tracing` filter matching `Slf4jLoggingFilter` and `Slf4jLoggingFilterSpec` cases 3 and 4; optional compatibility layer for `log` users depending on size | Refs #1219 |
| 4a (#1354) | Marker names and properties, `Slf4jLoggerSpec` line 143 | Closes #1354 |
| 4b | Child markers, `Slf4jLoggerSpec` lines 154 and 164 | Refs #1219 |
| 5 | Cause backtrace port and `std` adaptor, `Slf4jLoggerSpec` line 118 | Refs #1219 |
| 6 | After #304: `sourceThread`, `pekkoTimestamp`, `LogSource` derivation and `Logging(system, ...)` (`Slf4jLoggerSpec` 4 cases, `Slf4jLoggingFilterSpec` cases 1 and 2), remaining compatibility layer | Closes #1219 |

## MBT

MBT exempt #1219: translating `LogEvent` to `tracing` events is stateless.

The callsite table holds one `Mutex`, and its only externally visible invariants ("one callsite per shape" and "at most 1024 shapes") are both decided under that lock. Another thread may use a newly created callsite before registration with `tracing` finishes, in which case its interest remains `sometimes` and every event queries the subscriber's `enabled`. `tracing`'s own `DefaultCallsite` behaves identically during registration. Because no state transition depends on ordering, no Quint model is added; concurrency and capacity bounds are verified by the multithreaded and limit tests.
