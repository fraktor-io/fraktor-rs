# Dead-letter Info metadata (#458)

English | [日本語](./issue-458-dead-letter-info.ja.md)

Typed `Info` events emitted by the default listener expose the marker name, the innermost message type, and the kind of the outer recipient reference. The parts that match Pekko v2.0.0 are the marker name, the property key, and which message and recipient are inspected.

| Item | Pekko v2.0.0 | fraktor |
|---|---|---|
| Marker | The `LogMarker` attached to `Info` has name `pekkoDeadLetter` | `Info::marker_name()` returns `Some("pekkoDeadLetter")` |
| Property `pekkoMessageClass` | Recursively unwraps `WrappedMessage` and stores `getName` of the innermost JVM class | `Info::marker_property("pekkoMessageClass")` returns the innermost Rust type name (for example `i32`) after unwrapping known envelopes. `SystemMessage` uses its per-variant name. Unknown keys return `None` |
| Log class | `getClass` of the outer recipient reference | Existing integer value for the kind recorded on the outer recipient reference. `deadLetters` is -1, top-level is -2, child is -3, root guardian is -4, router head is -5, `TestActor` in `test-support` is -6, and unclassified is 0 |

The upstream baseline is `9fbd2283b1cf701c90a1223bf621942c191db61f`. Marker creation, property keys, message and recipient selection, and related tests are at [ActorLogMarker.scala 19-32](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/ActorLogMarker.scala#L19-L32), [DeadLetterListener.scala 137-164](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/event/DeadLetterListener.scala#L137-L164), [Logging.scala 958-968, 1738](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/event/Logging.scala#L1738), and [MarkerLoggingSpec.scala 18-66](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/event/MarkerLoggingSpec.scala#L18-L66).

## Public API and compatibility differences

> Historical note: this section records the design as of PR #543. The current code differs. `LogMarker` is now a struct with properties, dead-letter `Info` events carry a marker (`Info::marker()` is `Some`), and `LogEvent::marker_property` returns `Option<&MdcValue>`.

PR #543 added `marker_name` and `marker_property` to typed `Info`. A follow-up Option A implementation also added `marker_name(&self) -> Option<&str>` and `marker_property(&self, _key: &str) -> Option<&str>` with default `None` implementations to the `LogEvent` trait (`Info` delegates via fully qualified `Info::marker_name(self)` and `Info::marker_property(self, key)`, and `Error` implements it with `self.marker.map(|m| m.name())`). This lets common logging interfaces, including `EventSink::publish(&self, event: &dyn LogEvent)`, observe `pekkoDeadLetter`, `pekkoMessageClass`, and `SECURITY`. Marker support for `Warning` and `Debug` is out of scope for `#458`.

Remaining representation differences are separated into environment differences (`pekkoMessageClass` holds a Rust type name instead of a JVM class name, and `log_class` holds an existing `i32` integer instead of a JVM `Class[?]`) and a design choice (keeping the public `LogMarker` enum at `Security` only to preserve exhaustive `match` compatibility, so `Info::marker()` stays `None` for dead letters). `#458` completes with no breaking changes to existing public APIs.

Rust implementation references are `kernel/actor/logging/log_event.rs`, `kernel/actor/logging/info.rs`, `kernel/actor/logging/error.rs`, `kernel/event/dead_letter_listener.rs`, `kernel/actor/actor_ref/actor_ref_value.rs`, and `kernel/actor/logging/event_sink.rs` (all under `crates/fraktor-actor-kernel/src`). Previously on `main`, `kernel/executor/executor_value.rs:1106` assigned class 0 to every recipient.

## Regression coverage

On top of `main` `6e6d9a856bf073417fb5ea41146ec9f82a3e5412`, tests (`5ed26502e46d7869ae2daf0cc5fc25170e47e36e`) and production code (`ee60169fa506cc4327d6ae6341a7dc85d0b6bfff`) were landed in order in PR #543. Two more regression tests (`event_sink_observes_dead_letter_marker_and_log_class_through_log_event` and `dyn_log_event_reports_marker_consistently_for_ordinary_security_and_error_events`) were added to the [public API test suite](../../crates/fraktor-actor/tests/dead_letter_log_metadata_test.rs) to pin observation through `LogEvent` and `EventSink` (both were RED with `E0599` before the production change). See also the [internal tests](../../crates/fraktor-actor-kernel/src/kernel/event/dead_letter_listener_test.rs).
