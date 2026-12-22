# `#1658` `LoggingFSM` (Rolling Event Log and `debug.fsm` Output) Design Note

English | [日本語](./issue-1658-logging-fsm.ja.md)

- Target issue: [#1658](https://github.com/fraktor-io/fraktor-rs/issues/1658) (port FSM `LoggingFSM` and pass the 2 cases in `FSMActorSpec`)
- Authoring system/model: `antigravity / gemini-4-neon-medium` (design), `claude / claude-opus-5-5` (implementation and revision of this note to match the implementation)
- Upstream reference: Apache Pekko `v2.0.0` (commit `879512455865e4a81433c8c96fd11c2b95c5bd7d`)
  - `actor/src/main/scala/org/apache/pekko/actor/FSM.scala:171, 596-617, 733, 963-1026`
  - `actor-tests/src/test/scala/org/apache/pekko/actor/FSMActorSpec.scala:263-313, 315-333`
- Existing target files:
  - `crates/fraktor-actor-kernel/src/kernel/actor/fsm.rs`
  - `crates/fraktor-actor-kernel/src/kernel/actor/fsm_view.rs`
  - `crates/fraktor-actor-kernel/src/kernel/actor/actor_system/configuration/debug_settings.rs`
  - `crates/fraktor-actor-kernel/src/kernel/actor/actor_context.rs`
  - `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs:3140` (`publish_debug`)

---

## 1. Upstream Pekko `v2.0.0` specification (`file:line`)

| Feature | Upstream file and lines | Upstream behavior |
| :--- | :--- | :--- |
| `FSM.LogEntry[S, D]` | `FSM.scala:171` | `final case class LogEntry[S, D](stateName: S, stateData: D, event: Any)` |
| `LoggingFSM.logDepth` | `FSM.scala:967` | Default `0`. When `logDepth > 0`, records the most recent `logDepth` entries in a fixed-length ring buffer. |
| `LoggingFSM.debugEvent` | `FSM.scala:733, 969` | Default `FSM` returns `false`; `LoggingFSM` reads `context.system.settings.FsmDebugEvent` (`pekko.actor.debug.fsm`). |
| `processEvent` logging and recording | `FSM.scala:986-1009` | (1) When `debugEvent` is true, logs `processing Event(<event>,<stateData>) from <srcstr> in state <stateName>` at debug (`srcstr` is a `String` such as `"state timeout"` at `FSM.scala:820`, `"timer " + name`, `ActorRef.toString`, or `"unknown"`). (2) When `logDepth > 0`, records `(stateName, stateData, event)` into the ring buffer **before calling the state function**. (3) After `super.processEvent`, when `debugEvent && oldState != newState`, logs `transition <oldState> -> <newState>` at debug. |
| `startTimer` debug log | `FSM.scala:596-598` | When `debugEvent` is true, logs `setting [repeating ]timer '<name>'/<timeout>: <msg>` at debug. |
| `cancelTimer` debug log | `FSM.scala:611-613` | When `debugEvent` is true, logs `canceling timer '<name>'` at debug. |
| `getLog` | `FSM.scala:1016-1024` | Returns `IndexedSeq[LogEntry[S, D]]` in oldest-first order. Reset on actor restart (L1014). |

---

## 2. Rust API shape (as implemented)

Scala's `trait LoggingFSM[S, D] extends FSM[S, D]` is a stackable trait, whereas fraktor's `Fsm<S, D>` is a concrete builder struct. Instead of adding a separate struct, opt-in methods are added to `Fsm<S, D>`. Default behavior for callers that do not opt in is unchanged (matching upstream `FSM` having `debugEvent = false`, `FSM.scala:733`).

| Upstream | Rust | Location |
| :--- | :--- | :--- |
| `pekko.actor.debug.fsm` (`Settings.FsmDebugEvent`) | `DebugSettings::with_fsm` / `fsm` | `debug_settings.rs` |
| `new Actor with LoggingFSM[S, D]` | `Fsm::enable_logging_fsm()` | `fsm_logging.rs` |
| `override def logDepth = n` + `getLog` | `Fsm::with_log_depth(n) -> FsmLogReader<S, D>`, `FsmLogReader::get_log()` / `log_depth()` | `fsm_logging.rs`, `fsm_log_reader.rs` |
| `FSM.LogEntry(stateName, stateData, event)` | `FsmLogEntry<S, D>` (`state_name`, `state_data`, `event`) | `fsm_log_entry.rs` |
| `toString` for state data | `Fsm::with_data_display()` (`D: Display`; falls back to type name, same shape as `with_state_display`) | `fsm_logging.rs` |
| `toString` for `FSM.Shutdown`, etc. | `impl Display for FsmStopReason` (`Normal`, `Shutdown`, `Failure(<cause>)`) | `fsm_stop_reason.rs` |
| `toString` for `StateTimeout` | `impl Display for StateTimeout`. State timeout events are built with `Message::with_display(StateTimeout)`. | `state_timeout.rs`, `fsm.rs` |
| `EventFilter.debug()` | `EventFilter::debug()` | testkit |

- The initial draft name `enable_logging` was changed to `enable_logging_fsm` to make the upstream correspondence explicit.
- Upstream calls `getLog` on `this` inside state functions. Because Rust state functions are closures, closures capture the `FsmLogReader` returned by `with_log_depth`. `D: Clone` is required only by `with_log_depth` so values can be copied into the log.
- On restart, the `Props` factory constructs a new `Fsm` and a new log, matching upstream "log is lost on restart" (`FSM.scala:1014`).

## 3. Where behavior lives

- **When `debugEvent` is read**: Upstream reads it as a `val` during construction. Rust reads `enable_logging_fsm && debug_settings().fsm()` in `Fsm::resolve_debug_event` at the start of `pre_start` and `initialize_before_install` (the earliest point where context is available, before the initial transition).
- **Around `processEvent`**: In the three `receive` entry points (normal message, named timer, state timeout) and the test-support timer marker path, `offer_event` / `process_event` is bracketed by `before_processing` and `after_processing`. Before processing, it emits the `processing` line and appends `(state, data, event)` to the rolling log (before calling the state function, `FSM.scala:996-1000`). Afterward, it emits `transition <old> -> <new>` only when the state name changed. Rust's event re-presentation (re-delivering the same event to the newly entered state) happens within one delivery, so it logs and records only once.
- **Timer log lines**: `setting [repeating ]timer '<name>'/<delay>: <msg>` is queued at the start of `FsmView::start_*` (before delay validation, matching upstream logging before `schedule` can throw, `FSM.scala:596-598`), and `canceling timer '<name>'` is queued in `FsmTimerState::cancel`, accumulated in call order in `FsmTimerState::debug_lines` and emitted at the start of `flush_timer_ops_result`. Because they flush after the state function and before the transition, line ordering matches upstream (processing -> setting -> transition). Stopping timers during `terminate` bypasses `FsmTimerState::cancel` and emits no lines (matching upstream `terminate` not calling `cancelTimer`). Starts and cancels via `TestFSMRef` go through the same path.
- **Delay formatting**: Matches `FiniteDuration.toString` (`<length> <unit>`, plural when length != 1). Because Rust `Duration` carries no unit, `finite_duration_text` in `fsm_view.rs` selects the largest unit that divides evenly (matching `Duration.fromNanos`: `1.5.seconds` formats as `1500 milliseconds`, zero as `0 days`).
- **Output path**: Upstream uses `log.debug` (emitted only when the log level is DEBUG). `ActorContext::log_debug` checks the event stream log level before forwarding to `Executor::publish_debug` (both event stream and sink, with the actor's class). Because `EventFilter` counts via the sink, it does not use the stream-only path from `LoggingReceive`.

## 4. Locking

- `FsmLogReader` holds `Arc<LockCell<VecDeque<Arc<FsmLogEntry<S, D>>>>>`. Inside the lock, only `Arc` handles are pushed or popped. Cloning `S` and `D` (`get_log`) and dropping evicted entries happen outside the lock (`lock-callback` and the repository rule against dropping external objects while holding a lock). `fsm_log_reader_test.rs` verifies both that an evicted entry's `Drop` can reacquire the same lock without deadlocking and that dropping the last handle releases the log (`Weak::upgrade().is_none()`).
- Timer log strings invoke user `Display`, so they are formatted outside `FsmTimerState`'s lock before being queued.

## 5. Tests

- `crates/fraktor-actor/tests/fsm_actor_spec.rs`: Both upstream cases with zero `#[ignore]`. Upstream `LoggingFSM[Int, Null]` data is represented by a test-local `Null` type displaying `null`.
- `crates/fraktor-actor/tests/fsm_logging_test.rs`: Negative controls (plain `Fsm` emits nothing even with `debug.fsm` on; `LoggingFSM` emits nothing with `debug.fsm` off; nothing emitted at INFO log level), plus repeating timer lines and `from state timeout` on state timeouts.
- `fsm_view_test.rs` (delay formatting) and `fsm_log_reader_test.rs` (ordering, capacity limit, depth 0, release, evicted entry drop).

## 6. MBT

Out of scope. The rolling log and debug log lines are observation hooks that do not alter state transitions, timers, or termination decisions (modeled by `fsm_transition.qnt` and related specs). The log is a bounded FIFO whose ordering and cap are exhaustively covered by unit tests.
