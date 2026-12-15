# #1225 Concurrent updates to EventStream logging settings from multiple contexts

English | [日本語](./issue-1225-event-stream-logging-guard.ja.md)

Target: [#1225](https://github.com/fraktor-io/fraktor-rs/issues/1225) (split out from #256 comment 7190615529). Upstream references are Pekko v2.0.0 `actor/src/main/scala/org/apache/pekko/event/Logging.scala` (`LoggingBus`) and `EventStream.scala`.

## 1. Current implementation and concurrent failure modes

| Operation | Implementation on `main` | Under concurrent calls |
|---|---|---|
| `init_unsubscriber` | Checks and installs under one `setup` lock (#462, PR #549). | Exactly one caller succeeds. Verified by `event_stream_init.qnt` and `concurrent_init_unsubscriber_succeeds_for_exactly_one_caller`. Unchanged in this issue. |
| `set_log_level` | Reads previous level (lock), adjusts subscriptions (unlocked), stores new level (lock). | Two callers compute diffs from the same previous level, leaving subscriptions out of sync with the stored level. For example, from `Warning`, one updates to `Debug` and the other to `Error`, leaving `Info` and `Debug` subscribed while the stored level is `Error`. |
| `start_unhandled_message_forwarder` | Checks flag (lock), then sets flag (separate lock). | Both pass the check and spawn two forwarders, turning one `UnhandledMessage` into two `Debug` events. |

Wrapping all of `set_log_level` in the `setup` lock does not work because `subscribe` calls `register_with_unsubscriber`, which re-acquires `setup` and deadlocks (#256 comment).

## 2. Upstream design

- `LoggingBus.setLogLevel` executes its entire body inside `guard` (`ReentrantLock`). `loggers` and `_logLevel` are guarded by `guard`, while unsubscriber state (`initiallySubscribedOrUnsubscriber`) lives in a separate `AtomicReference`. `subscribe` does not acquire `guard`.
- Because `guard` is a `ReentrantLock`, the owning thread can re-enter. `FunctionRef`'s `!` invokes its handler on the caller thread, so a `FunctionRef` receiving the `Debug` emitted by `subscribe` can call `setLogLevel` re-entrantly while other threads wait.
- `startDefaultLoggers` finishes subscribing each logger first, then writes `loggers` and `_logLevel` together under `guard`.
- `UnhandledMessageForwarder` is spawned via `systemActorOf(..., "UnhandledMessageForwarder")`. A second attempt fails with duplicate name (`InvalidActorNameException`, ignored), leaving one forwarder.

## 3. Design

### 3.1 Re-entrant guard (`event/reentrant_guard.rs`)

`ReentrantGuard` tracks an owner context and nesting depth. Like upstream `guard`, it provides mutual exclusion only and owns no data. Protected values stay inside short `setup` locks so inner re-entrant calls never create aliasing `&mut` borrows of outer state.

- Contexts are identified by `ExecutionHost::context_id` (the thread on `std`). When the host provides no ID, it falls back to the boundary's `reentry_context_id`, matching `GatedExecutor::declared_context`. `usize::MAX` represents "no context".
- When free, the guard records the caller's context with depth 1. When owned by the same context, it increments depth and proceeds. Another context sleeps on an execution host wait signal (`ExecutionHost::new_wait_signal`) instead of spinning. Refusal and waiter registration happen under the same lock as owner exit so wakeups are never missed. On exiting the outermost entry, the owner wakes all waiters (same pattern as `BlockingBoundedQueue`). Spinning would starve the owner if a higher-priority interrupt or task became a waiter (Cursor Bugbot finding on PR #1345).
- If the host cannot block callers (`new_wait_signal` returns `None`) while another context holds the guard, waiting would require spinning, so it panics with a diagnostic message, matching how the system permit rejects another context in D5.
- If the guard is held and the caller has no identifiable context, re-entry cannot be distinguished from another context and waiting could self-deadlock, so it panics with a diagnostic message, matching kernel `sync::lock` panicking on "re-entrant or concurrent use" in D5.
- Dropping `Entered` decrements depth and clears the owner at 0, even during panic unwinding.

The module is private inside `event`. `EventStream` is the sole user today; putting it in `sync` would require a parent re-export (policy pending), and putting it under `event_stream` would violate `module-wiring` because `event` re-exports from `event_stream` (only a direct parent of a leaf module may re-export). Move it to `sync` if other callers arise.

### 3.2 Changes to `EventStream`

- Add `logging_guard: Arc<ReentrantGuard>`, shared across clones.
- `set_log_level`: enter guard, read level and loggers via `logging_setup()`, apply subscription additions and removals in `level_changes(previous, level)` order, store the new level, and exit guard. Like upstream's two `for` loops, `level_changes` lists additions before removals (`main` previously interleaved add/remove per level; because added and removed levels are disjoint in a single call, the final subscriptions match and only `Debug` emission order aligns with upstream).
- `start_default_loggers`: subscribe loggers first, then write loggers and level together under the guard (upstream order; `main` previously wrote loggers first).
- `start_unhandled_message_forwarder`: check and set the flag under one `setup` lock.
- Lock ordering: guard before short `setup` and bus table locks. No path acquires the guard while holding `setup` or bus tables. `subscribe` does not acquire the guard, so calling `subscribe` under the guard cannot deadlock.

No public signatures change. Added helpers (`logging_setup`, `change_logger_subscriptions`, `context`, `level_changes`) are private.

### 3.3 Differences from upstream

None remain. Same-context re-entry passes and other contexts wait. The panic when a host without context IDs encounters a held guard applies only to threadless hosts that do not exist upstream.

## 4. Boundary with #256 (5a, permit waiting)

- This change does not wait on 5a. `EventStream` operations are already callable from multiple threads (as in `concurrent_init_unsubscriber_succeeds_for_exactly_one_caller`), and the guard is independent of the system permit. Concurrent tests cover permit-free operations (`set_log_level` and `start_unhandled_message_forwarder`).
- Check in 5a: `subscribe` and `unsubscribe` called under the guard perform non-blocking boundary posts (`BoundaryGate::post`) and `tell` calls to subscribers. Even after 5a, never introduce a path that waits for the permit while holding the guard, or an actor holding the permit and calling `set_log_level` would deadlock against a guard holder waiting for the permit. `tell` only enqueues onto a mailbox without acquiring the permit (`ActorRef::tell` -> `send_message`), so no such path exists today.
- Check in 5b (`BlockingBoundedQueue`): `tell` to a bounded mailbox with `pushTimeOut > 0` waits. Upstream also waits while holding `guard`, bounded by `pushTimeOut`.

## 5. Verification

- Quint: `crates/fraktor-actor/specs/event_stream_logging.qnt` (new, written solely from upstream `LoggingBus`). Models two contexts up to depth 2 and two callers starting the forwarder.
  - Invariants: `otherContextsWait` (at most one context has active calls), `guardMatchesCalls` (owner and depth match active calls), `noSelfWait` (owner never waits on itself), `loggersFollowTheLevel` (when idle and no nesting occurred, subscriptions match the stored level), and `oneForwarder`.
  - Upstream does not guarantee subscription consistency after nested calls (the outer call continues applying the diff computed before the inner call), so `loggersFollowTheLevel` is scoped to non-nested traces.
  - Negative controls: (i) unguarded read/update/store (`main` behavior), (ii) non-reentrant guard (`spin::Mutex`), and (iii) split-lock forwarder check/flag (`main` behavior). All three violate `invariant`.
- Rust replay: `event_stream_logging_mbt_test.rs`. The driver runs single-threaded by supplying explicit context IDs to the guard. Observed state is read through stream behavior (publishing one event per level to see which levels reach the logger, counting `Debug` events from one `UnhandledMessage`, reading the stored level, and checking whether the owner was blocked). All three negative controls are rejected on their specific divergences (subscriptions vs. level, `stuck`, forwarder count).
- Concurrency tests (`event_stream_test.rs`): 8 threads calling `set_log_level` concurrently end with subscriptions matching the stored level; 8 threads starting the forwarder concurrently produce one forwarder; calling `set_log_level` from inside a `FunctionRef` handler completes without blocking the outer call (run on a separate thread with a 10-second timeout). Unit tests for the guard live in `reentrant_guard_test.rs`.

## 6. Out of scope

- `start_unsubscriber` checks (lock), creates a handle, and calls `install_unsubscriber_once`, leaving a losing handle under concurrent calls. Upstream `EventStreamUnsubscriber.start` similarly spawns an actor per call and leaves losing actors behind, so this stays unchanged.
- `stop_default_loggers` reads loggers without acquiring the guard, matching upstream.
