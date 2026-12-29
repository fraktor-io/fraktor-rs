# Design: Start TerminatedUnsubscriber and DeadLetterListener on system startup (#431, #441)

English | [日本語](./issue-431-441-system-start.ja.md)

This document covers the design for [#431](https://github.com/fraktor-io/fraktor-rs/issues/431) and [#441](https://github.com/fraktor-io/fraktor-rs/issues/441). Both address what an actor system starts at startup, so they share one design. The upstream reference is Apache Pekko v2.0.0, and fraktor line numbers refer to `main` at `5af2eb3`.

Document status:

- **Owner-approved items**: D1, D2, D4, D5, and D6 in §7.
- **D3 decided as (i)**: Per the owner's decision, register only subscribers owned by this system for DeathWatch (§7.2).
- Changes since `0b494e3`: Based on feedback from two review passes (adversarial and advisory), switched the watch mechanism to shape C2 (§3.3), changed foreign-subscriber detection from address matching to checking whether the actor is owned by this system (§3.4), rewrote D3 with upstream line references (§7), and added RED and GREEN test handoffs (§4). The response mapping is in §10.

## 0. Summary

- Upstream `ActorSystem` starts two components during `start()`: if `log-dead-letters > 0`, it creates `DeadLetterListener`, and then it starts the event stream unsubscriber. Because the default is `log-dead-letters = 10`, both run on a default system.
- In fraktor, both start only via explicit calls (`start_dead_letter_listener`, `start_unsubscriber`). As a result, on a default system, stopped subscribers are not automatically removed and no `Info` dead-letter logs are emitted.
- After this change, `ActorSystem::with_setup` starts both at the end in the same order as upstream. All other constructors go through `with_setup`, so every system starts them.
- Matching upstream's message-based watch, the unsubscriber always posts a notice to the boundary except for the single startup pass. The executor rechecks subscription status during delivery and performs `watch` / `unwatch` (shape C2, §3.3). Subscription entry points never acquire the executor lock. This prevents panics both when subscribing from inside an actor (double borrow in prototype A) and when subscribing from another thread (lock contention in shape C).
- Public API signatures do not change. Three behaviors change: default system behavior, `start_dead_letter_listener` semantics (replaces instead of adding), and supporting `DeadLetterSettings` inside `Setup`.

## 1. Upstream behavior (Pekko v2.0.0)

### 1.1 Components started at startup, conditions, and order

| Item | Upstream lines | Details |
|:---|:---|:---|
| Construction and startup | `actor/ActorSystem.scala:271-283`, `:1114` | `ActorSystem.apply` returns `new ActorSystemImpl(...).start()`. `start` evaluates lazy `_start`. An unstarted system is never handed to callers |
| Stream construction | `ActorSystem.scala:983-985` | Creates `new EventStream(this, DebugEventStream)` and calls `startStdoutLogger` (`DebugEventStream` comes from `pekko.actor.debug.event-stream`) |
| Startup body | `ActorSystem.scala:1090-1112` (`_start`) | Runs in order: (1) `provider.init(this)` (starts default loggers), (2) `_initialized = true`, (3) if `settings.LogDeadLetters > 0`, `systemActorOf(Props[DeadLetterListener](), "deadLetterListener")`, (4) `eventStream.startUnsubscriber()`, (5) if `!terminating`, loads extensions |
| Condition values | `ActorSystem.scala:440-452` | `pekko.log-dead-letters`: `off`/`false` maps to `0`, `on`/`true` maps to `Int.MaxValue`, otherwise an integer. Suspension duration `infinite` maps to `Duration.Inf` |
| Default values | `actor/src/main/resources/reference.conf:58`, `:63`, `:68`, `:41` | `log-dead-letters = 10`, `log-dead-letters-during-shutdown = off`, `log-dead-letters-suspend-duration = 5 minutes`, `loglevel = "INFO"` |
| Unsubscriber start | `event/EventStream.scala:96-98`, `event/EventStreamUnsubscriber.scala:77`, `:83-95` | `startUnsubscriber` calls `EventStreamUnsubscriber.start`, which creates `systemActorOf(props, "eventStreamUnsubscriber-" + n)` on the internal dispatcher (`n` is a global counter starting at 1) and installs it on the stream via `initUnsubscriber` |
| Second initialization | `EventStream.scala:104-136` | `initUnsubscriber` returns `true` if no unsubscriber is installed yet and registers all existing subscribers. It returns `false` if one is already installed |

Key ordering point: the listener is created before the unsubscriber. Because the listener subscribes asynchronously in `preStart` (`DeadLetterListener.scala:57-61`), it is registered either during `initUnsubscriber` (existing subscribers) or via a subsequent `registerWithUnsubscriber`. In either order, the unsubscriber ends up watching the listener.

`loglevel` does not control whether the listener starts. The listener always publishes `Info` to the event stream. `loglevel` only determines whether the default logger receives that `Info`: `LoggingBus.setLogLevel` subscribes loggers only to classes at or below `loglevel` (`event/Logging.scala:70-90`).

### 1.2 Unsubscriber watch sequence

- On every subscribe, before mutating the table, `registerWithUnsubscriber` sends `unsubscriber ! Register(subscriber)` (`EventStream.scala:60-65`, `:142-152`, including duplicate subscriptions to the same channel). On its turn, the unsubscriber calls `context.watch(actor)` (`EventStreamUnsubscriber.scala:40-47`).
- On every unsubscribe, `UnregisterIfNoMoreSubscribedChannels(subscriber)` is sent (`EventStream.scala:71-89`, `:154-172`), even when unsubscribing from only one channel or from a channel not subscribed to. The receiving unsubscriber checks whether subscriptions remain: if `eventStream.hasSubscriptions(actor)` is still true, it does nothing; if false, it calls `unwatch` (`EventStreamUnsubscriber.scala:49-57`). Putting this check on the receiver avoids blocking callers (`EventStream.scala:154-160` doc).
- On receiving `Terminated(actor)`, the unsubscriber removes the actor from all channels via `eventStream.unsubscribe(actor)` (`:59-64`). This full unsubscription also sends another `Unregister` notice (`EventStream.scala:84-89`).
- Watching an already-stopped actor immediately yields `Terminated`, so an actor subscribed after stopping is also removed. Removal is asynchronous and happens after that notice arrives (`EventStreamSpec.scala:349-378` waits with `awaitAssert`).
- **Ordering guarantee**: Upstream does not guarantee ordering when two threads concurrently subscribe and unsubscribe the same actor. Reordered notices are allowed, and the worst case is a harmless leftover watch (`EventStreamUnsubscriber.scala:28-33`).

Because every watch goes through a message, subscribing from any thread never executes `watch` on the caller thread. Watch runs only on the unsubscriber's turn.

### 1.3 Watching actors from another system

- `registerWithUnsubscriber` (`EventStream.scala:142-152`) sends `Register` without checking which system owns the subscriber. The unsubscriber calls `context.watch` on every subscriber (`EventStreamUnsubscriber.scala:47`).
- `DeathWatch.watch` (`actor/dungeon/DeathWatch.scala:36-46`) sends `a.sendSystemMessage(Watch(a, self))` to the watched ref. The watched cell adds the watcher in `addWatcher` (`:183-191`). On termination, `tellWatchersWeDied` sends `DeathWatchNotification` to the watcher ref (`:134-142`). An already-stopped ref (such as `EmptyLocalActorRef`) replies to `Watch` with `DeathWatchNotification(existenceConfirmed = false)` (`ActorRef.scala:665-670`).
- Because everything travels through actor refs, cross-system watches within the same JVM work. Upstream tests rely on this: `EventStreamSpec.scala:349-378` stops an actor from the spec's `system`, subscribes it to another system `sys`'s stream, and waits for removal. `:397-452` subscribes a `TestProbe` from `system` to `sys`'s stream and checks watch/unwatch debug logs.

### 1.4 Behavior during system shutdown

- `finalTerminate` (`ActorSystem.scala:1143-1147`) requests stopping the listener before the guardian when `log-dead-letters-during-shutdown` is `off` (the default).
- In v2.0.0, the listener also skips counting dead letters during a coordinated shutdown that terminates the system (`DeadLetterListener.scala:171-197`, #3256). Suppression applies only when the setting is `off` and the actual shutdown reason is configured to terminate the system.
- Because the unsubscriber is a system actor, it stops together with the system guardian.

### 1.5 User-visible behavior

- Stopped subscribers are automatically removed from subscriptions and do not keep receiving published events.
- On a default system, a dead letter emits an `Info` log formatted per `DeadLetterListener.scala:137-165`:
  `Message [<type>] from <sender> to <recipient> was not delivered. [<n>] dead letters encountered. If this is not an expected behavior then <recipient> may have terminated unexpectedly. This logging can be turned off or adjusted with configuration settings 'pekko.log-dead-letters' and 'pekko.log-dead-letters-during-shutdown'.`
  `<type>` is the JVM class name, `<sender>` and `<recipient>` are `ActorRef` strings (`Actor[pekko://sys/user/a#uid]`, `ActorRef.scala:186-188`), and `source` is the recipient path. When the sender is not real (`isReal` is false), `from ...` is omitted. `Dropped` and `UnhandledMessage` use different verbs (`was dropped` and `was unhandled`).
- The 10th `Info` appends `, no more dead letters will be logged in next [5.000 min]` (`:111-122`), where `5.000 min` comes from `PrettyDuration.pretty` (`%.4g` plus unit abbreviation, `util/PrettyDuration.scala`). Starting from the 11th dead letter, nothing is logged for 5 minutes. The first dead letter after the window expires logs the suppressed count (`total - limit - 1`) and resets counting (`:124-135`).
- Calling `initUnsubscriber` on the system's event stream after startup always returns `false` (`EventStreamSpec.scala:380-395`).

### 1.6 Upstream tests

| Test | System config | What it relies on |
|:---|:---|:---|
| `EventStreamSpec.scala:380-395` ("not allow initializing a TerminatedUnsubscriber twice") | Default | Unsubscriber already started at startup (comment: "initializes an TerminatedUnsubscriber during start") |
| `EventStreamSpec.scala:320-347`, `:349-378`, `:397-452` | `configUnhandledWithDebug` (`:34-44`: `log-dead-letters = off`, `actor.debug.event-stream = on`) | Startup-initialized unsubscriber and its debug messages. `:349-378` and `:397-452` use actors from another system (§1.3) |
| `EventStreamSpec.scala:137-153` ("be able to log unhandled messages") | `configUnhandled` (`log-dead-letters = off`) | Listener is inactive. If active, `Info` would reach the `classOf[AnyRef]` subscriber and break `expectMsgAllOf` |
| `event/DeadLetterListenerShutdownSpec.scala:104-184` | Explicitly sets `log-dead-letters = on`, `loglevel = INFO` (`:63-72`) | Startup-initialized listener. Two of four cases (`:106-122`, `:124-135`) send dead letters during terminating `terminate`; two (`:137-157`, `:159-182`) send dead letters during non-terminating coordinated shutdown |
| `actor/DeadLetterSuspensionSpec.scala:46-101` | `loglevel = INFO`, `log-dead-letters = 4`, duration 2 s | Checks `DeadLetter`, `Dropped`, `Unhandled`, and `DeadLetter` in order by prefix match, then waits 2050 ms and checks resumption |
| `actor/DeadLetterSupressionSpec.scala:33-106` | `PekkoSpec` default | Checks only delivery of dead letters to subscribers, not logs |

`PekkoSpec.testConf` sets `loggers = ["org.apache.pekko.testkit.TestEventListener"]` and `loglevel = "WARNING"` (`testkit/src/test/scala/org/apache/pekko/testkit/PekkoSpec.scala`). Because `TestEventListener` extends `Logging.DefaultLogger` (`TestEventListener.scala:557`), `setLogLevel` subscribes it only to `WARNING` and higher severity. Therefore, in upstream tests, `EventFilter.info` does not capture `Info` from the default listener; tests asserting `Info` explicitly set `loglevel = INFO` (`DeadLetterSuspensionSpec.scala:46-49`, `DeadLetterListenerShutdownSpec.scala:68-69`).

## 2. Current state in fraktor (`main` `5af2eb3`)

### 2.1 Startup path

- System constructors (`ActorSystem::new`, `with_setup`, `with_setup_and_failure_catcher`, `with_failure_catcher`, `without_failure_catcher`, `with_dead_letter_trampoline`) all go through `with_setup` (`crates/actor/bundle/src/kernel/actor_system/actor_system_value.rs:103-200`). `with_extensions` (`:354-364`) also calls `new`.
- `with_setup` (`:115-144`) builds the executor, creates `EventStream::new(system, false)` (`:124`), applies `DispatchSettings`, `GuardianSupervisorStrategy`, and `Dispatchers` from `setup`, declares the four dead-letter subclass relationships, and returns. It starts neither the listener nor the unsubscriber.
- The stream debug flag is hardcoded to `false` (`:124`). There is no entry point equivalent to `pekko.actor.debug.event-stream`.
- Rustdoc (`crates/actor/bundle/src/kernel/event/event_stream.rs:74-78`) states that what Pekko starts at startup, the port starts on demand because the goal does not parse config strings.

### 2.2 Explicit start entry points

| Entry point | Lines | Behavior |
|:---|:---|:---|
| `ActorSystem::start_dead_letter_listener(&mut self, DeadLetterSettings) -> ActorRef` | `actor_system_value.rs:559-583` | Creates the listener (`function_ref` at `/system/DeadLetterListener`) inside the executor, releases the executor borrow, then subscribes to `DeadLetter`, `Dropped`, and `UnhandledMessage` (does not subscribe if `Off`) |
| `Executor::start_dead_letter_listener` | `crates/actor/bundle/src/kernel/executor/executor_value.rs:872-923` | Captures the clock (`:875`, copied by value; time is read per event), bus, sink (`:884`, shared slot so sinks installed later also receive events), and dead-letter ref. Overwrites `self.dead_letter_listener` (`:921`) |
| `EventStream::start_unsubscriber(&self)` | `event_stream.rs:185-213` | Creates a `function_ref` named `eventStreamUnsubscriber-<n>` (`n` starts at 0). Subsequent calls are no-ops (upstream creates an actor and rejects it in `init`) |
| `EventStream::init_unsubscriber(&self, ActorRef) -> bool` | `event_stream.rs:215-226` | Returns the same boolean result as upstream `initUnsubscriber` |
| Subscriber watch | `event_stream.rs:313-346` | `register_with_unsubscriber` calls `self.system.watch(...)` (`:330`) inline, and unsubscribing calls `self.system.unwatch(...)` (`:345`) inline. Both `lend` the executor. The unsubscribe path returns early in the caller if subscriptions remain (`:333-336`) |
| `DeadLetterSettings` | `crates/actor/bundle/src/kernel/actor/dead_letter_settings.rs:24-76` | Holds limit and suspension duration. `defaults()` is 10 and 5 minutes. Does not implement `Setup` |

Production code under `fraktor-actor/src` has zero calls to public `ActorSystem::start_dead_letter_listener` or `start_unsubscriber` (the executor's identically named method is called from the public wrapper at `actor_system_value.rs:576`). Only tests call them (`actor_system_value_test.rs:104`, `:109`, `:1330`; `tests/dead_letter_suspension_spec.rs:108`; `tests/dead_letter_routing_property_test.rs:411`, `:436`, `:460`, `:501`; `tests/event_stream_spec.rs:309`, `:647`, `:675`, `:706`, `:719`, `:738`).

### 2.3 `FraktorSpec` assembly

`crates/actor-testkit/bundle/src/fraktorspec/fraktor_spec.rs:109-139` creates the system with `ActorSystem::with_setup_and_failure_catcher`, then installs the dead-letter trampoline (`:130`) and event sink (`:132`). There is no public constructor taking `Setup`, and no config string.

### 2.4 Locking discipline

The executor is borrowed via `Executor::lend` (`executor_value.rs:3597`), which uses `try_lock` and panics with `"already borrowed: re-entrant or concurrent use"` if already borrowed (`crates/actor/bundle/src/kernel/sync.rs:61-63`). This triggers on both same-thread re-entrant borrows and cross-thread contention. Actor `receive` and `pre_start` run while the executor is borrowed, so calling anything that reaches `system.watch` from inside them panics. Similarly, if another thread borrows the executor while the system-driving thread calls `lend`, it panics. Currently, because no unsubscriber is installed, `register_with_unsubscriber` returns without touching the executor, so neither panic occurs.

### 2.5 Scope of `watch`

`Executor::watch` (`executor_value.rs:3098-3122`) writes only to the watcher system's executor table (`watchers`). It registers a watch only when the target is a live actor or function ref in that executor (`is_live`, `:3708-3713`). For anything else (another system's actor, an already-stopped ref, or an ask reply target), it immediately delivers `Terminated(existence_confirmed = false)`. Rustdoc documents this port limitation (`executor_value.rs:3082-3097`, `actor_system_value.rs:446-455`, `actor/actor_context.rs:548-557`), though no entry exists in the differences list.

### 2.6 System termination

`ActorSystem::terminate` (`actor_system_value.rs:635-640`) calls `Executor::stop_all` (`executor_value.rs:3527-3570`), which closes the boundary and function refs first (`:3531-3537`) and then drops all cells. Because there is no intermediate shutting-down phase, dead letters during shutdown do not occur. Telling after termination publishes nothing (`telling_the_dead_letters_handle_after_terminate_publishes_nothing` at `tests/dead_letter_routing_property_test.rs:519`). Nothing corresponding to `CoordinatedShutdown` exists in fraktor (0 matches across `crates/`).

### 2.7 Relationship to #240 and #191 designs

- The #191 design (`docs/design/issue-191-specs.md:224`) chose explicit start calls to avoid changing the system construction path. Line 374 noted that fraktor's unsubscriber runs only when `start_unsubscriber` is called, and line 487 left whether to start it by default as a decision outside #191. This design resolves that deferred decision in favor of starting at startup, matching upstream.
- Issue #240 item 1 concerns the listener stop envelope (`StopDeadLetterListener`, `executor_value.rs:350`, `:3752-3760`) stopping the current listener without checking generation. In this design, explicit start replaces the running listener (§3.2), and D2 allows configuring a non-suspending listener (`Count(n), None`) via `setup`. Consequently, a single explicit start can now trigger #240: if the setup listener hits its limit and stops itself, and `start_dead_letter_listener` is called before the stop envelope is delivered, the stale envelope stops the new listener. In the adversarial probe (`x240_...`), only 1 `Info` was emitted instead of the 3 expected if the new listener remained alive (in both shapes C and C2). Code inspection identified the stale envelope as the cause (no control run delivering the envelope before starting was executed). The default listener (10 count, 5 minutes) does not stop itself, so the default path does not hit this. Per D6, #240 stays separate, and this single-call reproduction path is added to #240 (§9).

### 2.8 Summary of upstream differences

| Item | Upstream | Current fraktor |
|:---|:---|:---|
| Unsubscriber | Starts at startup | Does not start; `system.event_stream().init_unsubscriber(..)` returns `true` |
| Stopped subscribers | Automatically removed | Remain subscribed; published events keep targeting them and turn into dead letters |
| `DeadLetterListener` | Starts at startup when `log-dead-letters > 0` (default 10) | Does not start; 0 dead-letter `Info` events on a default system |
| Subscribe and watch | Sends `Register` before mutating the table; watches on the unsubscriber's turn | Watches inline when an unsubscriber is installed |
| Cross-system actor watch | Delivered via actor refs (§1.3) | Not supported; immediately returns `Terminated` (§2.5) |

## 3. Target design

Production code will be written by muse. Below are the target functions and branches in shape C2, which passed prototyping. The prototype diff is attached to the report (`report-431-441-design-artifacts/protoC2-production.diff`, not to be applied verbatim).

### 3.1 Startup (`ActorSystem::with_setup`, `actor_system_value.rs:115-144`)

Bind the final `Self { .. }` (`:143`) to a variable and run the following before returning. None of this holds an executor borrow.

```rust
let mut system = Self { name: name.to_string(), executor, event_stream, setup, extensions: BTreeMap::new() };
// Pekko ActorSystemImpl._start (ActorSystem.scala:1099-1101): the listener when
// log-dead-letters > 0, then the unsubscriber.
let settings = system.setup.get::<DeadLetterSettings>().copied().unwrap_or_else(DeadLetterSettings::defaults);
if settings.limit() != DeadLetterLogLimit::Off {
  system.start_dead_letter_listener(settings);
}
system.event_stream.start_unsubscriber();
system
```

- Order matches upstream: listener first, then unsubscriber. When the unsubscriber starts, the already-subscribed listener is watched (§3.3 step 1). The reverse order reaches the same final state, but matching upstream keeps the sequence aligned.
- The clock is captured at listener start time (`executor_value.rs:875`). Calling `set_clock` after construction does not affect the default listener (D5 in §7, owner-approved).
- Add `impl Setup for DeadLetterSettings {}` (D2 in §7, owner-approved). When absent from `setup`, use `defaults()` (10, 5 minutes), matching upstream `reference.conf`. Passing `Off` in `setup` never creates a listener, matching `log-dead-letters = off` (`ActorSystem.scala:1099-1100`).

### 3.2 Explicit start (`ActorSystem::start_dead_letter_listener`, `actor_system_value.rs:567-583`)

Change semantics from adding another listener to replacing the running listener (D1 in §7, owner-approved). Keep the signature unchanged.

```rust
let limit = settings.limit();
// The running listener is replaced: Pekko's listener unsubscribes itself in postStop.
let previous = Executor::lend(&self.executor, |executor| executor.take_dead_letter_listener());
if let Some(previous) = previous {
  self.event_stream.unsubscribe_all(Some(previous.clone())).ok();
  Executor::lend(&self.executor, |executor| executor.stop(&previous));
}
let listener = Executor::lend(&self.executor, |executor| executor.start_dead_letter_listener(settings));
// (remainder unchanged: subscribe to the 3 channels unless Off)
```

- Add `pub(crate) fn take_dead_letter_listener(&mut self) -> Option<ActorRef>` (`self.dead_letter_listener.take()`) on `Executor`.
- Unsubscribing the old listener first matches the effect of upstream `postStop` (`DeadLetterListener.scala:69-70`), where the stopping listener unsubscribes itself. Waiting for unsubscriber `Terminated` would let dead letters reach the old listener in the interim. Synchronous unsubscription before stopping and replacement via the public entry point are port-side mechanisms.
- Calling with `Off` stops the default listener and returns an unsubscribed handle, matching existing `Off` behavior.
- Update rustdoc (`:559-566`) from `"a system that never calls this starts no listener"` to state that a default system already starts the listener and this method replaces it.

### 3.3 Unsubscriber watch (shape C2; `event_stream.rs:313-346`, `executor_value.rs:3749-3767`)

1. **Perform only the startup registration inline.** `activate_unsubscriber` (`event_stream.rs:313-318`) watches subscribers already in the table (on a default system, only the listener) inline. Add `pub(crate) fn watch_if_owned(&self, watcher, target)` on `WeakActorSystem`, which calls `lend` and invokes `Executor::watch` only when the target is owned by this system (§3.4). If the system is already gone (`self.executor.upgrade()` is `None`), do nothing. This runs inside `with_setup` (no borrows held, no other thread holds the system yet) or when a caller explicitly starts an unsubscriber on a separate stream created with `EventStream::new`.
   Implementation handoff: `with_setup` can obtain the boundary before publishing the system. For an explicit `init_unsubscriber` on a separate stream after publication, an empty stream still stores the handle and returns `true` the first time and `false` the second time without needing to borrow the executor. If the system has already been dropped, skip posting to the boundary and watching. If the system is alive and the executor is borrowed, keep a pre-captured reference to the boundary and deliver initial subscriber registrations through it. Do not use the prototype's `shard_boundary()` on this path because it requires `upgrade` and `lend` just to fetch the boundary and panics even on an empty stream after drop or during a borrow.
2. **Afterward, always mutate the table first and post a notice for subscribe and unsubscribe.** Replace `self.system.watch` / `unwatch` in `register_with_unsubscriber` and `unregister_if_no_more_subscribed_channels` with posting a notice without acquiring the executor lock. Define `pub(crate) struct UnsubscriberNotice { unsubscriber, subscriber, register: bool, bus: EventStreamBusWeak }` in `event_stream.rs` and call `boundary.post(Envelope::new(unsubscriber.clone(), Message::new(notice), unsubscriber))`.
   - The early return on unsubscribe when subscriptions remain (`:333-336`) may stay as-is. Upstream sends a notice on every unsubscribe and lets the receiver check (§1.2); returning early in the caller produces the same outcome, while concurrent threads still require the receiver-side recheck (step 3).
   - After `terminate`, the boundary is closed so posts are discarded (`ChannelBoundary` test `posting_after_close_is_discarded`). After dropping the system, retained handles only post to the boundary held by `StreamSetup` without touching the system (verified in G4).
3. **The executor rechecks during delivery.** Add a branch in `Executor::deliver` (`executor_value.rs:3749-3767`) parallel to `StopDeadLetterListener`:

```rust
if let Some(notice) = message.downcast_ref::<UnsubscriberNotice>() {
  let owned = self.owns(&notice.subscriber);
  let subscribed = notice.bus.upgrade().is_some_and(|bus| bus.has_subscriptions(&notice.subscriber));
  if notice.register {
    if owned && subscribed {
      self.watch(&notice.unsubscriber, &notice.subscriber);
    }
  } else if !subscribed {
    self.unwatch(&notice.unsubscriber, &notice.subscriber);
  }
  return;
}
```

- **Unregister recheck** matches upstream `UnregisterIfNoMoreSubscribedChannels(actor) if eventStream.hasSubscriptions(actor)` (`EventStreamUnsubscriber.scala:49-50`). Without it, if two threads interleave as `unsubscribe table mutation -> subscribe table mutation -> subscribe post -> unsubscribe post`, the watch on a live subscriber gets dropped and it is not removed on stop (the #431 symptom; Quint in §5 produces a counterexample).
- **Register recheck** is not in upstream, which allows reordered notices to leave a harmless extra watch (`EventStreamUnsubscriber.scala:28-33`). C2 updates the subscription table before posting `Register`; posting first could miss the watch if delivery ran before the table update. The port rechecks because the executor's `watchers` table would otherwise retain the watch until the actor stops. Equivalence is judged after draining notices: subscribed actors receive events and stopped actors are removed. Debug event counts and timing are observed separately (§11 A2). Because this does not strengthen upstream guarantees, no entry in the differences list is needed.
- Doing the single startup pass inline avoids the regression in prototype B (always post), which left an envelope on the boundary immediately after system creation and failed 7 existing tests (§6.1). Keeping the boundary empty right after creation preserves `ChannelBoundary` observations (`has_pending`, `run_one`, `await_envelope`).
- Why existing `on_termination` (`executor_value.rs:726-731`) was not used: (1) it cannot handle an actor subscribed after stopping, whereas upstream and `watch` immediately deliver `Terminated` and remove it (`EventStreamSpec` case 14); (2) it runs on every actor stop in the system, adding overhead to non-subscribers; (3) upstream uses `watch`.

### 3.4 Detecting whether an actor is owned by this system

Shape C compared the subscriber path's address (`pekko://<system-name>`, `actor_system_value.rs:236-238`) with the unsubscriber's address. That fails to distinguish two systems with the same name: a foreign subscriber is treated as local, watched, deemed already stopped by `Executor::watch`, and immediately sent `Terminated`, silently dropping its subscription and losing published messages (adversarial cases `a06` and `a06b`; both `main` and upstream deliver).

Shape C2 checks executor ownership rather than name by adding `pub(crate) fn owns(&self, target: &ActorRef) -> bool` on `Executor`:

- A mailbox ref is owned if its mailbox executor key matches this executor's key (same as existing `is_local`, `executor_value.rs:706-708`). Because the key does not change after stopping, a stopped actor from this system is still owned, so `watch` immediately sends `Terminated` and unsubscribes it (matching upstream).
- A function ref (such as a test probe) is a boundary ref, so `is_local` is false. Record keys of function refs created by this executor and treat keys in that set as owned. `function_refs` cannot be used because stopped function refs are removed from it (`executor_value.rs:2983`). The prototype stored a `BTreeSet<(u64, u32)>` of created function-ref keys on the executor (growing by 16 bytes per created function ref). Alternatively, `FunctionBoundary` can store and expose the creating executor's key to avoid unbounded growth. Behavior is identical, so muse may choose either (if adding a method to public trait `ShardBoundary`, report it as a public API addition).
- The dead-letter handle and ask reply targets are neither, so `owns` returns `false` and they are not registered. Upstream dead-letter handles ignore `Watch` anyway (`ActorRef.scala:717-722`), keeping the subscription intact. Upstream ask reply targets accept `Watch` (`AskSupport.scala:635-641`), keeping the subscription alive so publish completes the ask; C2 skips registering them, so the subscription stays alive and the ask completes (`a08`), whereas shape C dropped them immediately and broke the ask.

Per D3, only subscribers owned by this system are registered. Cross-system DeathWatch is tracked in #449.

### 3.5 What does not change

- Separate streams created via `EventStream::new(weak, debug)` still do not auto-start an unsubscriber, matching upstream `new EventStream(system, false)`.
- Differences in unsubscriber naming (`eventStreamUnsubscriber-0` vs. upstream `-1`) and listener path (`/system/DeadLetterListener` vs. upstream `/system/deadLetterListener`) are out of scope (§9).
- Shutdown suppression (`log-dead-letters-during-shutdown`) remains unported per #191 item 8. Because fraktor's `terminate` has no intermediate shutdown window, default (`off`) observations match upstream (G2).

### 3.6 Rustdoc and test notes that become stale

| Location | Current text | Direction to update |
|:---|:---|:---|
| `event_stream.rs:74-78` | What Pekko starts at startup, the port starts on demand | Unsubscriber starts at system startup (loggers and unhandled forwarder remain unchanged) |
| `event_stream.rs:112-115` (`subscribe`) | Enabling debug logs subscriptions as debug and starts watching subscribers | Watching starts via notice whenever an unsubscriber is active, regardless of debug (including duplicate subscriptions) |
| `dead_letter_log_limit.rs:35-41` (`Unlimited`) | Loops unless unsubscriber is started | System stream runs unsubscriber by default, though a loop remains possible while a stopped `Info` subscriber's notice has not yet been delivered (§9 item 6) |
| `dead_letter_settings.rs:24-40` | Passed directly to `start_dead_letter_listener` | Supply via `setup` or replace via `start_dead_letter_listener`. Clock is captured at start time; on boundaries returning no time, replace after `set_clock` or suspension will not lift (§9 item 5) |
| `actor_system_value.rs:559-566` | A system that never calls this starts no listener | Default system starts one; calling this replaces it |
| Both `run_one` methods | Return value description | Returns `true` when delivering an internal notice envelope; may return `false` if `pre_start` only posted after the initial poll, leaving the notice for the next call (§11 A11) |
| `tests/event_stream_spec.rs:40-46` (test author) | Port's `ActorSystem::new` does not start unsubscriber | Case 15 uses the system stream; cases 13, 14, 16, and 17 stay on a separate stream because there is no system debug flag (§7 D4) |

## 4. Handoff to the test author (Sonnet)

### 4.1 Tests that start RED (fail on `main`, pass after the fix)

R1 through R5 use a default `FraktorSpec::new` system without calling `start_dead_letter_listener` or `start_unsubscriber`. Probe copies are in `report-431-441-design-artifacts/tmp431_441_probe.rs` and `review-431-441-design-adversarial-artifacts/review431_probe.rs` (throwaway; do not commit as-is). C2 probe output is in `report-431-441-design-artifacts/protoC2-probe-output.txt`.

| # | Upstream reference | Input | Expected | Result on `main` | Caught mutations |
|:---|:---|:---|:---|:---|:---|
| R1 | `EventStreamSpec.scala:380-395` | `spec.system().event_stream().init_unsubscriber(probe.ref_handle())` | `false` | `true` (fails) | M2 |
| R2 | `reference.conf:58`, `DeadLetterListener.scala:151-154` | Tell `1_i32` to a stopped echo actor | 1 event to an `Info` subscriber on the event stream; check full text and `source` separately (see note below) | 0 events (fails) | M1 |
| R3 | `DeadLetterListener.scala:111-122`, `reference.conf:58`, `:68` | Tell 11 messages to a stopped actor | 10 `Info` events; 1..9 have `[n]`; 10th has `[10] dead letters encountered, no more dead letters will be logged in next [5.000 min]. If this is ...`; 11th is absent | 0 events (fails) | M1 |
| R4 | Input from `EventStreamSpec.scala:320-347` and partial observation from `:349-378` (no debug, same system) | Subscribe an actor to the system stream, stop it, await `Terminated`, and drive the system | Re-subscribing the same actor returns `true` (was removed) | `false` (fails) | M2 |
| R5 | `DeadLetterListener.scala:57-61` (subscribe from inside an actor) | Spawn an actor whose `pre_start` subscribes to the system stream, drive it, then stop it | (a) No panic; (b) after stopping, re-subscribing returns `true` | (a) passes, (b) fails | M2, M8 |
| R6 | `ActorSystem.scala:1099-1100`, `EventStreamSpec.scala:34-41` (`log-dead-letters = off`) | System configured with `DeadLetterSettings::new(Off, None)` in `setup`; send 1 message to a stopped actor | 0 `Info` events | Passes with 0 (`main` ignores `setup` and has no listener; paired with R7 to prove `setup` is read) | M9 |
| R7 | `DeadLetterListener.scala:98-109`, `ActorSystem.scala:440-444` | System configured with `DeadLetterSettings::new(Count(2), None)` in `setup`; send 3 messages to a stopped actor | 2 `Info` events; 2nd contains `[2] dead letters encountered, no more dead letters will be logged. ` (no `in next [...]` since no suspension duration); 3rd is absent | 0 events (fails) | M9, M1 |
| R8 | `EventStreamUnsubscriber.scala:49-57` | In-crate unit test: (a) deliver a hand-crafted `Unregister` notice for a subscribed actor; (b) deliver a hand-crafted `Register` notice for an unsubscribed actor | (a) Watch remains; (b) watch is not added (inspect executor `watchers`) | Does not compile because notice type does not exist yet (use the type name from §3.3 step 2) | M5, M4 |

Notes:

- **R2 message text**: Upstream's test for a normal first dead letter is `DeadLetterSuspensionSpec.scala:53-62`, `:70-73` (`INFO`, count 4, 2 s), which checks a prefix containing `java.lang.Integer` and `Actor[...#uid]`. R2 is a port-side test checking default startup. `i32` and the path format reflect fraktor's current formatting (the recipient formatting gap is in §9 item 4). Assert both the full text (including punctuation and trailing config setting names) and `source` (recipient path) separately.
- **R3**: Default count 10 and 5 minutes come from `reference.conf:58`, `:68` and `DeadLetterListener.scala:111-135`, and `5.000 min` from `PrettyDuration.scala`. Upstream's `DeadLetterSuspensionSpec.scala:70-101` uses count 4 and 2 seconds without asserting the duration string. R3 tests only the defaults: receive messages 1 through 10 checking `[n]`, then assert `expect_no_message` after the 11th. Resumption after 5 minutes is not tested here (existing `dead_letter_suspension_spec.rs` covers resumption with count 4 and 2 seconds by setting a clock and replacing the listener).
- **R4**: Upstream `:349-378` uses an actor stopped in another system. R4 is a same-system regression and does not count as a port of that upstream case.
- **R5**: Upstream has no double-borrow test. Because the failure catcher turns a panic into a supervisor decision, failures can be missed if only `ok` is checked. Assert that `pre_start` succeeded, ran exactly once, answered a ping before stopping, and emitted 0 `Error` events before checking re-subscription after stop (the adversarial review caught prototype A by checking the `Error` count).
- **R6 and R7** verify D2. R6 alone cannot distinguish reading `setup` from accidentally having no listener, so pair it with R7.
- **R8** catches M5 (missing `Unregister` recheck) and M4 (missing `Register` recheck). Single-threaded public API calls in C2 cannot reorder notices, so public tests cannot catch M5 or M4. Write an in-crate unit test delivering hand-crafted notices; two-thread reordering is covered by Quint in §5.
- R2, R3, and R7 observe `Info` via an **`Info` subscriber on the event stream**. Because upstream publishes `Info` to the stream regardless of `loglevel`, this matches upstream semantics. `EventFilter::info()` can also count them, but fraktor's event sink ignores `loglevel`, whereas upstream's default `PekkoSpec` (`loglevel = WARNING`) does not capture these `Info` events with `EventFilter.info` (§1.6). If using `EventFilter`, add a note that the test models a `reference.conf` default (`INFO`) system.

### 4.2 Tests that stay GREEN (pass on `main` and after the fix)

| # | Input | Expected | What it protects | Shape C | C2 |
|:---|:---|:---|:---|:---|:---|
| G1 | Subscribe a probe from a differently named system to a system's stream, drive both, then publish | Probe receives the message | §3.4 (D3 decision) | Pass | Pass |
| G2 | Leave messages in a mailbox, call `terminate`, then tell; install a recording sink | 0 occurrences of `dead letters encountered` | §3.5 termination behavior (different inputs from upstream `ShutdownSpec`'s 4 cases; see §4.4) | Pass | Pass |
| G3 | Call `start_dead_letter_listener(Unlimited, None)` explicitly, then send 1 dead letter | Exactly 1 `Info` (not 2) | §3.2 replacement (D1) | Pass | Pass |
| G4 | Retain a handle to `system.event_stream()`, then subscribe and unsubscribe (a) after `terminate` and (b) after dropping the system | No panic; in (b) only the subscription table changes | §3.3 step 2 | Pass | Pass |
| G5 | Another thread repeatedly subscribes and unsubscribes the same function ref while the main thread runs `tell` and `run_until_idle` 20,000 times | Neither thread panics | §3.3 step 2 (subscribe entry points take no lock) | **Fail** | Pass |
| G6 | With two systems sharing the same name, subscribe one system's function ref (and a `FraktorSpec` test actor) to the other's stream, drive, then publish | Delivered | §3.4 (ownership check, not name comparison) | **Fail** | Pass |
| G7 | An actor receives `"sub-sender"`, subscribes `context.sender()` (an ask reply target), then publishes | The ask completes via publish | §3.4 (ask reply targets are not registered) | **Fail** | Pass |

G5 through G7 correspond to adversarial cases `a07`, `a06`/`a06b`, and `a08`; on upstream Pekko 2.0.0 runs, they respectively do not fail, deliver, and complete.

### 4.3 Existing tests that fail after the fix (3 tests across the full C2 suite, same 3 as C)

All three assume that neither the listener nor the unsubscriber is running.

| Test | Failure | Classification and fix direction |
|:---|:---|:---|
| `tests/event_stream_spec.rs:355` (unhandled case) | `the unhandled message was not delivered` (`:371`) | **Mismatch with upstream premise.** Upstream's second system uses `configUnhandled` with `log-dead-letters = off` (`EventStreamSpec.scala:34-41`, `:137-153`). The port omitted this config and relied on having no listener. Match upstream by setting `Off` on the subscribed system via D2 `setup` or D1 replacement (both passed in prototyping) and keep expecting `UnhandledMessage(42)` and `Debug`. Do not skip `Info` by reading extra messages, which would lose upstream's `Off` condition. `Actor[...]` formatting belongs to #318 |
| `src/kernel/executor/executor_value_test.rs:1290` (stage3 cost) | `sent.arc_clones()` is `10000` (expected `4000`) | **#234 condition 1 gate.** See "Cost" below |
| `tests/dead_letter_routing_property_test.rs:332` (loop case) | `left: []` (`:363`) | **Mismatch with upstream premise.** The test comment states the system does not start an unsubscriber. After the fix, stopped subscribers are removed, yielding `[]` just like upstream. To preserve PR #230's regression check (failing delivery to a remaining subscriber wraps once and drains), exercise the path where a dead letter occurs while a stopped subscriber is still subscribed. In C2, **subscribing after stopping and sending `SuppressedMsg` before driving the system** hits that path (the subscribe notice has not been delivered yet). In prototyping, the original expectation (`dead:other:to=<subscriber>`, count 1) passed, and driving afterward removed the subscriber (`resubscribe == true`). Split into two assertions: default system removal and the loop-prevention regression using this ordering |

**Cost (stage3 `a_send_to_a_stopped_actor_clones_the_sender_and_the_recipient_and_does_not_walk_back`)**

- This test verifies revision condition 1 (number of `Arc` clones) from the #234 design. `docs/design/issue-234-multithread-executor.md:909-910` states that condition 1 is part of the owner-approved scope and any breach must be reported to the owner via the reviewer with counts and reasons.
- Counts measured on C2 (`N = 1000`, telling a stopped actor):

| System | Clones per send | Breakdown (total) | Locks per send |
|:---|:---|:---|:---|
| Listener `Off` via `setup` | 4 | path 2000, mailbox target 1000, boundary target 1000 | 1.000 (1.001 through delivery) |
| Default system (listener active) | 10 | path 5000, mailbox target 1000, boundary target 4000 | 1.000 (1.001 through delivery) |

- The extra 6 clones (3 path, 3 boundary target) come from delivering the dead letter to the listener's function ref and the listener counting it and publishing `Info`. Lock count is unchanged. Upstream's default system also routes through the listener, so the increase itself matches upstream.
- Direction: because this test measures the port's no-listener send-cost contract, configure this module's `system()` (`:1052`) with `Off` in `setup` at construction time to keep `4N` (D2; passed in prototyping). Raising the assertion to `10N` would stop verifying the no-listener contract. Add a companion assertion recording the default path's `10N` count and breakdown.
- **#234 condition 1 assessment**: The default path is `10N` (above the `4N` baseline), while the `Off` path at construction is `4N` (within baseline). Report both numbers and the reason for the delta to the owner (§9 item 7).

All other tests in `fraktor-actor` and `fraktor-testkit` passed on prototype C2. Tests relying on explicit start (`dead_letter_suspension_spec.rs:108`, `dead_letter_routing_property_test.rs:411-501`, `actor_system_value_test.rs:101-111`, `:1325-1342`, `event_stream_spec.rs` cases 13-17) passed unchanged thanks to replacement (D1).

### 4.4 Upstream test porting scope

- Rewrite `EventStreamSpec` case 15 (L380) to use the system stream (R1) so the same guarantee is not counted twice. Cases 13, 14, 16, and 17 use a system stream with `actor.debug.event-stream = on` upstream; because fraktor lacks a system stream debug flag, keep them on a separate stream (D4 in §7, owner-approved). Cases 14, 16, and 17 use actors from another system upstream (§1.3); the port uses the same system, which ties to D3.
- All four cases in `DeadLetterListenerShutdownSpec` (two during terminating `terminate`, two during non-terminating coordinated shutdown) require `CoordinatedShutdown`, which does not exist in fraktor, so they cannot be ported in this design. Adding the node to the ledger is in #414's scope and separate from the feature prerequisite (`CoordinatedShutdownSpec` is `unported`, `ledger/nodes.yaml:2113-2138`).
- Ledger triage for `actor-tests:EventStreamSpec` (`ledger/nodes.yaml:2625-2650`) lists #318 (`open`) alongside #431, so fixing #431 alone does not turn that node green.
- Keep `actor-tests:DeadLetterSuspensionSpec` (`ledger/nodes.yaml:2166-2192`) replacing the clock and explicitly starting the listener (D1, D5), counted separately from R2/R3 default-startup tests. `actor-tests:DeadLetterSupressionSpec` (`:2139-2165`) tests delivery only and is not evidence for #441's `Info` logging.

## 5. Quint

### 5.1 Decision

- Do **not** modify existing `crates/actor/kernel/specs/interface/dead_letter_listener_contract.qnt` or `docs/design/specs/dead_letter_listener_test.qnt`. Both model only the listener's counting state machine, which this design does not change, and neither mentions explicit startup (0 grep matches for `start_dead_letter_listener`, `explicit`, or `start-up`).
- The startup sequence itself (`listener -> unsubscriber`) is a single sequential path inside `with_setup` before the system is returned, with no interleaving, so it needs no model on its own.
- Because §3.3's watch protocol allows two caller threads to interleave table mutations and posts, `crates/actor/bundle/specs/event_stream_unsubscriber.qnt` was rewritten for shape C2 (the prior version modeled both inline and posted paths).

### 5.2 Model contents

- State: `started`, `alive`, `subscribed`, `watched`, `pending` (posted notices, delivered in order), `outbox` (per-caller-thread notices whose table mutation happened before posting), `terminatedQ` (`Terminated` messages to the unsubscriber, delivered in order), `lockedBy` (for the broken shape C variant, while a caller holds the executor lock), and `panicked` (system-driving thread's `lend` rejected). Subscribers are `0` (the listener, the only subscriber allowed before unsubscriber start), `1`, and `2`. Caller threads are `1` and `2`.
- Actions: `listenerSubscribesBeforeStart`, `startUnsubscriber` (watches existing subscribers inline), `subscribe(t, s)` and `unsubscribe(t, s)` (mutate table and enqueue in `outbox`), `post(t)`, `stop(s)`, `deliverNotice` (recheck then `watch`/`unwatch`), and `deliverTerminated`. Broken-variant actions: `lockToWatchBug(t)` / `watchAndUnlockBug(t)` (shape C inline locking watch) and `deliverNoticeWith(false, ...)` (recheck disabled).
- Invariant `invariant`: at `quiescent` states (empty `pending`, `outbox`, `terminatedQ`, and no lock held), (1) no stopped subscriber remains subscribed (#431 observation), (2) every live subscriber is watched, and (3) no unsubscribed actor is watched. At all states, (4) only live actors are watched, and (5) the system-driving thread's `lend` is never rejected. Property (3) is a port-specific property forbidding the harmless leftover watches that upstream permits (§3.3).

### 5.3 Verification results (`quint 0.32.0`)

| Check | Command | Result |
|:---|:---|:---|
| Typecheck | `quint typecheck crates/actor/bundle/specs/event_stream_unsubscriber.qnt` | Passed |
| Run tests | `quint test ...` | All 8 passed (5 valid, 3 broken-variant) |
| CI simulation | `bash scripts/quint-check-specs.sh` (all specs) | Exit 0, 0 `::error`; this spec: `No violation found`, max trace length 21 |
| Long simulation | `quint run --invariant=invariant --max-steps=40 --max-samples=30000 --seed=1/2/3` | `No violation found` on all 3 seeds |
| (a) Broken variants violate | `--step=stepBugNoRegisterRecheck` / `stepBugNoUnregisterRecheck` / `stepBugLockToWatch` (`--max-steps=30 --max-samples=30000 --seed=7`) | All 3 reported `[violation]` under `invariant`, and violated invariants (3), (1)+(2), and (5) respectively when checked individually. As a control, `stepBugNoRegisterRecheck` did not violate (1). The 3 `bug...Test` runs also show concrete violation traces |
| (b) Action coverage | `--witnesses` (seed 7, 10,000 samples) | `startUnsubscriber` 100%, listener pre-subscribe 49.24%, `post` 100%, 2 threads concurrently in-flight 96.75%, notice delivery 100%, `Terminated` delivery 94.26%, `stop` 99.99%, `unsubscribe` 77.06%. Proving non-vacuous invariants: quiescent with subscribers 41.40%, quiescent after stop 75.48% |

### 5.4 Correspondence to production (target shape C2; re-verify after muse lands changes)

| Model | Production (§3 design) |
|:---|:---|
| `listenerSubscribesBeforeStart` | `start_dead_letter_listener` inside `with_setup` (subscribes to 3 channels before unsubscriber exists) |
| `startUnsubscriber` | Final `start_unsubscriber` -> `activate_unsubscriber` -> `watch_if_owned` in `with_setup` (watches existing subscribers inline) |
| `subscribe(t, s)` / `unsubscribe(t, s)` | Bus table mutation in `EventStream::subscribe` / `unsubscribe` / `unsubscribe_all` |
| `post(t)` | `boundary.post(UnsubscriberNotice)` in `register_with_unsubscriber` / `unregister_if_no_more_subscribed_channels` |
| `deliverNotice` | `UnsubscriberNotice` branch in `Executor::deliver` (recheck then `watch` / `unwatch`) |
| `stop(s)` | Executor stops the actor and emits `Terminated` to watchers (removing the watch) |
| `deliverTerminated` | Unsubscriber handler closure in `start_unsubscriber` calling `bus.unsubscribe_all` |
| `watchedAfterWatch` / `terminatedAfterWatch` | `Executor::watch` (`executor_value.rs:3098-3122`; calls `enqueue_termination` for stopped targets) |
| `lockToWatchBug` / `watchAndUnlockBug` | Shape C `try_watch` (`Executor::try_lend`); absent in C2 |

### 5.5 Scope and blind spots

- Non-owned subscribers (§3.4: foreign systems, ask reply targets, dead-letter handle) are outside the model; all modeled subscribers belong to the same system.
- Subscribing after termination or drop (G4) is not modeled.
- Only one system-driving thread is modeled; concurrent delivery under #234's multi-threaded executor is not modeled.
- Stale stop envelopes (#240) are not modeled.
- Subscriptions aggregate all channels per actor; partial channel unsubscription returns early via `has_subscriptions` in production and never reaches the unregister path.
- `quiescent` assumes posted notices are eventually delivered; `run_one` returning `false` while leaving a notice queued (§9 item 3) and loops stalling delivery (§9 item 6) are not modeled.
- State space is bounded to 3 subscribers, 2 caller threads, and 3 queued posts. Because this is simulation, it is not exhaustive.

## 6. Prototype comparison

Four prototypes were built in a throwaway worktree from `origin/main` (`5af2eb3`) and compared with the full `cargo test -p fraktor-actor -p fraktor-testkit --features fraktor-actor/test-support --no-fail-fast` run. The worktree was deleted; diffs and failing test lists are attached to the report.

### 6.1 Four designs and results

| Design | Shape | Full suite result | Probe tests |
|:---|:---|:---|:---|
| A | §3.1 and §3.2 only (unsubscriber watches inline) | 4 failures: unhandled case, stage3 cost, loop case, `a_tell_after_the_system_terminated_publishes_nothing` (foreign collector unsubscribed immediately) | R1-R3 passed. R5 `pre_start` subscribe panicked with `"already borrowed"` (swallowed by catcher so it looked ok) |
| B | A + always post watches to boundary + skip watching foreign systems by address on delivery | 10 failures: the 3 non-foreign failures from A plus 3 `adaptor::channel_boundary` tests (envelope left on boundary right after creation), 2 stage3 `run_one` tests, and 2 `receive_timeout_clock_test` `await_envelope` tests | R5 panic gone |
| C | B + watch inline when unborrowed (`try_lend`), post when borrowed + recheck on delivery + skip foreign systems by address inline too | 3 failures (§4.3) | R1-R5 and G1-G4 passed. Adversarial pass failed G5 (other thread), G6 (same name), and G7 (ask reply target) |
| **C2** | Inline at startup only, always post afterward + recheck on delivery + check ownership by executor (§3.3, §3.4) | 3 failures (§4.3, same 3 as C) | R1-R7, G1-G7, and 28 adversarial probes passed (`a12b` excluded per §9 item 6) |

Removing C's foreign-system check (tested against probes and `event_stream_spec`) failed G1 and the unhandled case (even with `Off`), dropping foreign subscribers immediately after subscription. The full-suite failure of `a_tell_after_the_system_terminated_publishes_nothing` in A had the same root cause. B's full-suite run already included the delivery-side check.

### 6.2 Prototype output (C2)

- R1: `init_unsubscriber=false`
- R2: `Info:Message [i32] from pekko://R2/system/testActor-5 to pekko://R2/user/$20 was not delivered. [1] dead letters encountered. If this is not an expected behavior then pekko://R2/user/$20 may have terminated unexpectedly. This logging can be turned off or adjusted with configuration settings 'pekko.log-dead-letters' and 'pekko.log-dead-letters-during-shutdown'.`
- R3 (10th): `... was not delivered. [10] dead letters encountered, no more dead letters will be logged in next [5.000 min]. If this is not ...`; 11th did not arrive
- R4: `resubscribe=true`. R5: `panicked=false starts=1`, `resubscribe=true`, `FraktorSpec` variant `starts=1 errors=[]`
- R6 and R7: `setup` `Off` gave `infos=0`; `Count(2)` gave `infos=2`
- G1: `got=["M:7"]`. G2: `infos=0`. G3: `infos=1`. G4: no panic after `terminate` or `drop`
- G5: `main_panicked=false worker_ok=true worker_iters=1498232` (main thread panicked in shape C)
- G6: two same-named systems gave `got=["M:7"]`, `FraktorSpec` variant received 1 (0 in shape C)
- G7: `ask_completed_by_publish=true` (`false` in shape C)
- Reordering probe `a03` (subscribe outside, unsubscribe inside, keep paused with `run_one`, re-subscribe outside, then stop): `after_stop_resubscribe=true`
- Loop case restructured per §4.3: passed with original expectation, and `resubscribe=true` after driving
- Foreign stopped subscriber (`a13`): not removed (`resubscribe=false`); upstream removes it (D3 difference)

Running the same probes on `main` failed R1 (`true`), R2 (`expected 1 event(s) ... but found 0`), R3 (timed out after 3 s), and R4 (`false`). R5's lack of panic and G1-G7 also passed on `main`.

## 7. Decisions

### 7.1 Owner-approved items

| # | Decision |
|:---|:---|
| D1 | `start_dead_letter_listener` replaces the running listener |
| D2 | `impl Setup for DeadLetterSettings`, read by `with_setup`. Do not add a constructor taking `Setup` on `FraktorSpec` |
| D4 | Do not add a system stream debug flag; keep `EventStreamSpec` cases 13, 14, 16, and 17 on a separate stream (reversed in #1360: added `DebugSettings::with_event_stream` and verified all 4 on the system stream) |
| D5 | Default listener uses the clock at start time |
| D6 | Keep #240 out of this design (add the single-call path from §2.7 to #240) |

### 7.2 D3: Subscribers from another system (owner decided (i))

**Upstream handling** (§1.3 references):

- Registers all subscribers: `registerWithUnsubscriber` sends `Register` without inspecting the subscriber's system (`EventStream.scala:142-152`).
- Watches all subscribers: the unsubscriber calls `context.watch(actor)` on every subscriber (`EventStreamUnsubscriber.scala:47`), sending a `Watch` system message to the watched ref (`DeathWatch.scala:36-46`), whose cell records the watcher (`:183-191`).
- Removes on stop: the stopped side sends `DeathWatchNotification` to the watcher ref (`:134-142`), and the unsubscriber calls `eventStream.unsubscribe(actor)` on `Terminated` (`EventStreamUnsubscriber.scala:59-64`). Already-stopped targets reply immediately to `Watch` (`ActorRef.scala:665-670`).
- Works across systems because every step travels via actor refs. Upstream tests `EventStreamSpec.scala:349-378` and `:397-452` rely on this with actors from another system.

**Can fraktor match this? Yes, but it is large (size 8; size 5 even if scoped only to event stream)**

fraktor's `watch` writes only to the watcher system's executor table; the watched system does not know about the watcher (`executor_value.rs:3098-3122`; targets absent from the local table immediately get `Terminated`, `:3111-3121`, `:3708-3713`). The only path from a ref to its owning executor is normal message delivery: mailbox refs go through their mailbox to the dispatcher's execution queue (`dispatch/mailbox.rs:186` `executor()` is the dispatcher, not `Executor`), and function refs go directly to `FunctionBoundary`'s handler (`executor/function_boundary.rs`). The notification path from the stopped side back to a foreign watcher already exists (`enqueue_termination` sends `Terminated` via normal send for non-local watchers, `executor_value.rs:4585-4607`). Matching upstream requires: (1) transporting `Watch`/`Unwatch` via refs to the watched executor (intercepted during mailbox delivery and routed from `FunctionBoundary` to its executor), (2) replying `Terminated(existence_confirmed = false)` from closed mailboxes and closed function refs (upstream `EmptyLocalActorRef.specialHandle`), (3) storing foreign watchers on the watched side and notifying them on stop (notification side already exists), (4) notifying foreign watchers when the watched system calls `terminate` (currently `stop_all` drops cells without notifying; #271), and (5) updating the port-limitation rustdoc and tests for `ActorContext::watch`, `ActorSystem::watch`, and `is_terminated` (§2.5, 3 locations). Implementing (1)-(5) as general DeathWatch is size 8; an event-stream-only path still needs (1), (2), and (4) at size 5 and diverges from upstream's general watch design. Not prototyped (assessed by code inspection).

**Options compared at decision time**

| Option | Details | Differences list | Reference score (Jev) |
|:---|:---|:---|:---|
| (i) Register only subscribers owned by this system (adopted) | Shape in §3.4. Foreign subscribers are not removed on stop (weaker than upstream). Ask reply targets are not registered (upstream removes them after reply). Fixes #431's core behavior (same-system stopped subscribers and `Info`). Cross-system watch is tracked separately as general watch | List #449 as a temporary difference (§8) | 0.75 |
| (ii) Implement cross-system watch first | Steps (1)-(5) above; implement #431 afterward | Not needed (close #449) | 0.17 |
| (iii) Build an event-stream-only cross-system path | Size 5; general watch limitation remains | #449 not needed, but watch limitation remains | 0.08 |

The reference score is Jev (`jev-latest`) selection probability with low confidence (`0.62`), given only an English summary of upstream handling, fraktor's watch scope, steps (1)-(5) with sizes, and consequences, without access to the repository or prototypes. Because confidence is low, it is not treated as evidence.

The owner adopted (i). #431 fixes automatic unsubscription for same-system subscribers, and cross-system cases follow these conditions:

1. Record #449 in the differences list and do not count upstream foreign-subscriber cases as ported in the ledger.
2. Queue #449 in the divergence-closure track.
3. Default to implementing general cross-system DeathWatch when restoring upstream behavior in #449.

## 8. Differences list

Split the "Current fraktor behavior" column of #431 and #441 in `docs/pekko-differences.md` into "Current `main`" and "Target of #431/#441 design". Both remain `open` until the production fix lands, when they will be removed or closed.

Entry for #449 reflecting D3 (note: #449's body states that indistinguishable same-named systems leave stopped subscribers behind, whereas shape C's address check caused the opposite: immediate unsubscription and silent loss of published messages; C2 checks ownership instead of name, removing that failure mode):

| Category | Topic | Upstream lines | fraktor behavior | Issue | Closure track | Status |
|:---|:---|:---|:---|:---|:---|:---|
| Temporary (restore upstream) | Event stream unsubscriber does not watch subscribers not owned by the system (foreign actors, ask reply targets) | `EventStream.scala:142-152`, `EventStreamUnsubscriber.scala:40-47`, `:59-64`, `dungeon/DeathWatch.scala:36-46`, `:134-142`, `EventStreamSpec.scala:349-378`, `:397-452` | After #431, the unsubscriber watches only actors and function refs owned by that system's executor (checked by executor, not name). Foreign subscribers are not automatically removed on stop, and ask reply targets remain subscribed after reply. Upstream watches both via refs and removes them on stop. Caused by fraktor's watch not crossing systems (`executor_value.rs:3082-3097` port limit) | #449 | Divergence-closure queue (6c); default plan is general cross-system DeathWatch | open |

## 9. Remaining items (deferred)

| # | Item | Disposition |
|:---|:---|:---|
| 1 | #240 can trigger with a non-suspending `setup` listener and a single explicit start (§2.7) | **Track in issue**: append this single-call path (`Count(n), None` in `setup`, self-stop, then explicit start) to #240's body (coordinator writes). Updated §2.7 |
| 2 | Subscribing an ask reply target immediately unsubscribed it (shape C) | **Fixed**: C2 checks ownership and skips registering ask reply targets, keeping the subscription alive so ask completes (G7). Remaining subscribed after reply is covered by D3(i) (§8) |
| 3 | Return value of a turn delivering only internal notices | Q17 returns `true`, then `false`. Distinguish from `Create`/`pre_start` posting a new notice after the initial poll (§11 A11) |
| 4 | Dead-letter message recipient formatting (upstream `Actor[path#uid]` vs. fraktor path) | **Track in issue**: needs a new differences entry (coordinator files issue). #318 covers only `Actor[...]` in unhandled warnings. Default startup makes this formatting visible on every dead letter. R2 uses fraktor's current format |
| 5 | On boundaries returning no time (`ShardBoundary::monotonic_time` defaults to `None`, `shard_boundary.rs:47-49`), default listener suspension never expires | **Keep in design**: per D5. Document in `DeadLetterSettings` rustdoc that on timeless boundaries callers must replace the listener via `start_dead_letter_listener` after `set_clock` (§3.6). Not runtime-tested |
| 6 | With an `Unlimited` listener and a stopped `Info` subscriber, if a dead letter occurs before its `Register` notice is delivered, the `Info` loop never terminates (C2 probe `a12b` did not finish in 590 s; `main` also loops) | **#457**: default limit (10) suspends at 10 and stops (`a12` stops at 10). Upstream lets the unsubscriber get a turn and remove the subscriber, whereas fraktor's single-threaded trampoline does not deliver notices mid-loop. Shape C avoided this because external subscribe watched inline. Document this window in `Unlimited` rustdoc (§3.6). Lock-free removal of closed-mailbox subscribers during subscribe is stronger than upstream and not adopted |
| 7 | Stage3 default-path clone cost `10N` (§4.3) | **Report**: report the `10N` count (exceeding #234 condition 1's `4N`) and rationale to the owner via the reviewer. Keep `4N` in the test with `Off` and add a check recording `10N` on the default path |
| 8 | Unsubscriber numbering start (`-0` vs. upstream `-1`) and listener path (`DeadLetterListener` vs. upstream `deadLetterListener`) | **Keep in design**: out of scope (§3.5). No differences entry added |

## 10. Responses to the two review passes (fixes before tests)

| Feedback | Resolution |
|:---|:---|
| Adversarial 1: Subscribing from another thread panics the system-driving thread | Switched to shape C2 (§3.3); subscribe entry points take no lock. Added G5. Added two threads and broken shape C variant to Quint (§5) |
| Adversarial 2: Subscriber from another system with the same name is immediately unsubscribed | Changed detection to executor ownership (§3.4). Added G6. Noted the misstatement in #449's body (§8) |
| Adversarial 3: Stage3 cost hits #234 condition 1 | Measured default path (`10N` with breakdown). Test keeps `4N` using `Off` at construction and reports `10N` to the owner via the reviewer (§4.3, §9 item 7) |
| Adversarial 4: No RED tests catching M5, M9, or M4 | Added R6 and R7 (M9), and R8 (M5, M4). Added a "Caught mutations" column to §4.1 |
| Advisory P07: Conditions under which unregister notices are sent | Updated §1.2 to state that upstream sends a notice on every unsubscribe and checks on the receiver; explained the port's early return in §3.3 step 2 |
| Advisory P08: Explanation of mailbox ordering | Updated §1.2 and §3.3 to note that upstream makes no ordering guarantee and allows leftover watches (`EventStreamUnsubscriber.scala:28-33`), and justified the `Register` recheck as a port-side property |
| Advisory D01: Boundary between #431 and #449 | Scoped #431's differences row to auto-removal of system-owned subscribers and linked non-owned subscribers to D3 (#449) (§8) |
| Advisory D03: #449 and prototype evidence | Grounded evidence in prototype A and C without the foreign-system check (§6.1). Separated different-named and same-named systems (§3.4, §8). Drafted #449 body correction (§8) |
| Advisory D04: #240 path opened by D2 | Updated §2.7 and queued addition to #240 (§9 item 1) |
| Advisory T02, T03: Differences between R2/R3 and upstream | Documented in §4.1 notes |
| Advisory T04: Foreign-system condition in R4 | Documented in §4.1 notes; not counted as a port of upstream `:349-378` |
| Advisory T05: Detecting R5 panic | Documented in §4.1 notes |
| Advisory T11: Using `Off` at construction in the cost test | Documented in §4.3; enabled by approved D2 |
| Advisory T12: Preserving the old path in the loop test | Documented the restructured order in §4.3 and verified it passes with the original expectation in prototyping |

## 11. Pre-merge review fixes (`fix3`)

The instructions below target commit `9bad566`. Production line numbers refer to that commit, and Scala line numbers refer to Pekko v2.0.0. `ES` denotes `event_stream.rs` and `E` denotes `executor_value.rs`.

### Handoff to muse

**A1: Cross-thread stream construction.** Upstream `EventStream.scala:34` does not borrow the dispatcher during construction. `ES115-122,363-388` and `weak_actor_system.rs:226-248` use `Executor::try_lend` for both boundary lookup and initial watch. In Q10, this brief borrow collided with the system thread's `lend` and panicked at `sync.rs:62` in all 7 runs. The root cause shared with A8 is that callers can obtain the boundary only when the executor is unborrowed, even while the system is alive.

| Boundary-passing option | Mechanism and cost |
|---|---|
| Adopted: pass a weak boundary at system construction | In `ActorSystem::with_setup`, downgrade the boundary before moving it into `Executor::new`. Pass `Weak<dyn ShardBoundary>` through `WeakActorSystem::new`, `Clone`, `ActorSystem::downgrade`, and test-support `Executor::weak_system` (`actor_system_value.rs:115-125,522-524`, `E784-787`). `ActorSystem` can store and reuse the weak handle created at startup. In `EventStream::new`, verify system liveness once by upgrading the weak system ref, then upgrade the weak boundary and store it in an immutable field on the stream. Subsequent posts use that field by reference |
| Alternative: store a weak boundary on the stream | Uses the same construction path, but requires upgrading and dropping a temporary strong reference on every notice. Once captured at construction, `ShardBoundary::close` on shutdown discards further posts, so per-notice lookup has no advantage |

Remove `StreamSetup::boundary`, `capture_boundary`, `try_watch_if_owned`, and the now-unused `try_lend`. Under #234 ownership rules (design lines 350-355 and 1538-1540), the adopted option only shares the existing boundary per stream construction. It adds no shared ownership to cells or messages, puts no boundary in notices, and does not clone mailbox `Arc`s per delivery. Constructing from a dropped system yields no boundary; existing streams use the closed boundary (Q11, Q18).

**A8/C1: Initial registration.** Upstream sends `Register` for each existing subscriber (`EventStream.scala:108-120,142-151`). In `ES251-256,344-388`, creating a separate stream and explicitly calling `init` inside an actor failed both boundary lookups and dropped initial registrations. Make public `init_unsubscriber` and `start_unsubscriber` install the handle and post to the captured boundary for each initial subscriber, so explicit `init` does not need an unborrowed executor (Q05). The existing borrow in public `start` to create the function ref itself is separate from this registration step.

Add a dedicated internal entry point for the system's own startup (`actor_system_value.rs:142-151`). After starting the listener, create the unsubscriber function ref, install the handle and collect initial subscribers, and watch them directly inside `Executor::lend` after checking ownership and subscription before returning the system. Share callback creation with public `start`, and never call the public `function_ref` entry point from inside `lend`. Release the setup guard before touching the bus, watch, or post. This keeps the boundary empty right after startup while preventing explicit `init` during execution from colliding with other threads' `lend`.

**A2: Subscribe and unsubscribe debug logs.** Upstream sends `Register` on every subscribe and for initial subscribers (`EventStream.scala:60-65,119`). On receiving `Register`, the unsubscriber emits `watching` and then calls `watch`. On receiving `Unregister`, if subscriptions remain it does nothing; otherwise it emits `unwatching` and then calls `unwatch` (`EventStreamUnsubscriber.scala:40-47,49-57`; both emitted only when debug is enabled).

Route explicit-start initial registrations (`ES344-358`) through the same `Register` path and include the stream's debug flag in `UnsubscriberNotice`. Remove pre-post `watching`/`unwatching` emission from `register_with_unsubscriber` and `unregister_if_no_more_subscribed_channels` in `ES`. In `E3809-3824`, when handling `Register` with debug enabled, publish the existing `watching` message containing the target path once to the notice's bus, then call `watch` if `owned && subscribed`. In `Unregister`, inside the `!subscribed` branch right before `unwatch`, check the flag and publish `unwatching` once. Thus subscribing and immediately unsubscribing before delivery emits `watching` then `unwatching` in order, and duplicate subscriptions emit one `watching` per `Register` (Q07). The system startup entry point uses `debug = false`. Q08 is compared against Pekko K1b with system debug enabled. Initialization debug logging is tracked below, and the `Terminated` debug message wording difference is tracked in #465.

**A3: Guardian termination notification.** Upstream guardians are `LocalActorRef` (`ActorRefProvider.scala:545,565,593`). `FaultHandling.scala:180-211,247-266` waits for children to stop and calls `tellWatchersWeDied` in `finishTerminate`. In the port, `user_guardian_down` is set before asking children to stop (`E1668`). On `PoisonPill` or `Kill`, watchers must be notified after children stop.

Add `guardians_told: bool` (initially `false`) to `Executor`. `Executor::reserve_termination` is called either from `stop_user_guardian` when there are no top-level actors or when the last child is removed during termination (`E2612`). On the first call only, set `guardians_told = true` and call `notify_watchers(&guardian, true, false)` in order for `user_guardian`, `system_guardian`, and `root_guardian`. Keep setting `termination_reserved` as before.

Extend the liveness check in `Executor::watch` (`E3127-3151`) to include `target matches one of this executor's three guardians by ref && !self.guardians_told`. A watch registered mid-shutdown while children are still alive stays registered until children finish stopping; a watch registered after notification triggers immediate `Terminated`. Keep ownership checks so absent paths and same-named foreign refs are excluded (Q13, G6). In `system.terminate()`, `stop_all` clears the watcher table; this pre-existing termination difference from `main` is out of scope here.

**A11/C3: `run_one`.** Manual dispatcher return values have no Pekko API equivalent. Align rustdoc on `actor_system_value.rs:635-640` and `weak_actor_system.rs:299-305` with `E3233-3259`: a call that delivers an internal notice `Envelope` polled at the start returns `true`; a call where `Create`/`pre_start` posts a notice after the initial poll and delivers neither a normal message nor an `Envelope` may return `false`, leaving that notice for the next call. Keep the implementation's return values unchanged (Q17, Q09).

### Handoff to the test author

Replace probe prints with the assertions below. Some fail on `9bad566` and others catch mutations.

| Fixed case | Input | Expected |
|---|---|---|
| Q10 (A1) | Synchronize on a barrier; one thread loops calling `new` on the same weak system while the system thread runs `tell` and `run_until_idle` 20,000 times. Set a stop flag even on panic before joining | Both threads actually execute and complete without panicking |
| Q08 (A2) | On a separate `debug = true` stream, subscribe a `Debug` collector and actor `x` first, then `start` and drain | `watching` emitted once each for collector and `x`; after stopping `x` and draining, re-subscribing returns `true` |
| A2 delivery order | Start a `debug = true` stream, subscribe a `Debug` collector and drain. Subscribe and fully unsubscribe `x` back-to-back, then drain | `watching` and `unwatching` for `x`'s path arrive once each, in that order |
| Q07 (A2) | On the same debug stream, subscribe `x` twice to the same channel and drain | Second subscribe returns `false`; `x` gets 2 `watching` events total |
| Q18 (A1, add to G4) | Keep a weak handle and ref, drop the system, create two new streams from the weak handle, register a subscriber on one only, and explicitly `init` both | Neither panics from creation through first `init_unsubscriber`; first `init` on a stream created from a dropped system returns `false` (`EventStream.scala:105-107`) |
| Q13 (A3) | Subscribe `/user` and `/user/nobody` to `i32` on the system stream, drain, and re-subscribe. Spawn one top-level actor, watch both the child and `/user` with the same observer, send `PoisonPill` to `/user`, and drain | Re-subscribe returns `false` for `/user` and `true` for `/user/nobody`. Observer receives `Terminated` once each in order: child then `/user` |
| Q13 mid-stop watch | Send `PoisonPill` to `/user` with a top-level actor, advance one `run_one` while the child is still alive, and watch both child and `/user` with the same observer | Draining delivers `Terminated` once each in order: child then `/user` |
| Q01 | On the system stream, for both a local function ref and a `TestProbe`: subscribe -> drain -> stop -> drain -> re-subscribe to the same channel | Both return `true`. Mutation M13 (omitting insertion into `owned_function_keys`) turns both `false` and fails this case |
| Q05 (A8/C1) | Inside an actor, construct a separate stream, subscribe target 1, and explicitly `init` with a prepared recorder; drain and stop. Outside, subscribe target 2, drain, and stop | Initial `init` returns `true`. After each stop and drain, recorder receives one `Terminated` for each target |
| Q17 (A11) | On an idle system, externally subscribe a function ref and call `run_one` twice without telling; repeat from the same state via the weak system entry point | Returns `true`, then `false`. When a normal message is also enqueued (Q09), returns `true` twice and delivers 1 normal message |
| Q17 post-poll (A11) | On an idle system, spawn an actor whose `pre_start` subscribes to the system stream and call `run_one` 3 times | `false` -> `true` -> `false`; the notice posted by `Create` on call 1 is delivered on call 2 |
| C5 / `EventStreamSpec` case 15 | At `event_stream_spec.rs:703-714`, pass `probe` to `init` on a freshly created `spec.system().event_stream()`; remove manual `start` and the old comment | Returns `false` (`EventStreamSpec.scala:380-395`). Fails if startup is omitted. Counted as the same requirement as R1 |

Update the header note at `event_stream_spec.rs:40-46`: explain that cases 13, 14, 16, and 17 explicitly start a separate stream because debug cannot be enabled on the system stream (D4), and remove the statement that case 15 starts manually.

### Differences to file by operations

| Draft title | Draft body (upstream, current behavior, affected usage) |
|---|---|
| Attach marker and recipient log class to dead-letter `Info` | `DeadLetterListener.scala:156-164` and `ActorLogMarker.scala:31-32` specify a `pekkoDeadLetter` marker carrying recipient and message classes. `E926` uses class 0 with no marker. Visible when reading default-system `Info` as structured logs. Separate from body `Actor` formatting (#456) |
| Start unsubscriber sequence numbering at 1 | `EventStreamUnsubscriber.scala:90` uses `incrementAndGet`; `ES57,227` `fetch_add` uses the previous value starting at 0, so the first per process is `-0`. Created on default startup and visible in internal ref names |
| Match dead-letter listener path `/system/deadLetterListener` | `ActorSystem.scala:1099-1101` uses `deadLetterListener`; `E914` uses `DeadLetterListener`. Appears in both default startup and explicit replacement, distinguishable via path resolution/comparison (Q02) |
| Emit initial subscriber count debug log on first debug-stream `init` | `EventStream.scala:110-119` emits one `initialized unsubscriber` `Debug` containing the handle and initial subscriber count on success. `ES344-358` omits it. Observable on explicit `debug = true` start (default system stream has `debug = false`). Distinct from per-subscriber `watching` in A2 |
| Allow at most one caller to succeed on explicit `EventStream` `init` (C2) | `EventStream.scala:108-134` lets only the CAS winner return `true`. `ES251-256,344-346` checks emptiness and stores in separate lock intervals, so concurrent `init` via distinct handles can both return `true` (code inspection only). System auto-start runs once before publication. Track pre-existing concurrent explicit `init` in a separate issue: perform check and store under one guard so only the winner registers initial subscribers |

### Documentation and ledger handoff

- On differences row 96 (#431), mark auto-start and removal of stopped local subscribers as restored, and link foreign systems and ask targets to #449. On row 101 (#441), mark default `Info`, `Off`/`Count`, and explicit replacement as restored, leaving the `Unlimited` loop under #457. Update "Current `main`" on both rows.
- Record recipient/sender `Actor[path#uid]` formatting and R2's path formatting in a standalone row for #456. Add one row each for the five items in the table above once issue numbers are assigned. A2 and A3 close via the fixed cases in this PR.
- S306 compares delivery results only; S630 and §3.6 distinguish turns that deliver an internal notice from turns that leave a post-poll notice queued. When restoring C5 case 15, remove the #431 reason ("system does not start") from `ledger/nodes.yaml:2625-2650` triage; keep the node status unchanged because #318 and the foreign-system limitation remain.

### `fix5`: Allow re-entering the same system from a `Debug` subscriber (handoff to muse)

At `f3176c6`, when `Executor::deliver` receives `UnsubscriberNotice`, it calls `EventStreamBus::publish` while holding `Executor::lend`. In Pekko v2.0.0, a dedicated actor processes `Register` and `Unregister` in order and publishes `Debug` (`EventStreamUnsubscriber.scala:39-57,83-90`). `FunctionRef` handlers run synchronously during send (`ActorRef.scala:865-873`). In Rust, if that handler calls `WeakActorSystem::function_ref`, borrowing the same executor fails.

**Adopted design.** Complete `watch` or `unwatch` on the turn receiving the notice, and return the `Debug` event to publish along with the upgraded `EventStreamBus` to the driver. Return this payload when debug is enabled: always on `Register` (including initial and duplicate registrations), and on `Unregister` only when no subscriptions remain at delivery time. In both `ActorSystem` and `WeakActorSystem`, publish after `Executor::lend` returns and releases its guard, and deliver the next notice only after the synchronous handler returns. Consecutive subscribe and full unsubscribe still log `watching` then `unwatching` in order. Re-enqueuing a debug `Envelope` onto the boundary would still borrow the executor during delivery, so publishing must move outside the borrow regardless.

muse returns this publish request from `Executor::run_task`, exits `run_until_idle`'s inner loop when a request is returned, publishes outside the borrow, and resumes draining without re-borrowing on every normal message. `run_one` returns `true` for delivering one notice `Envelope`. Neither path adds `Arc` clones to normal delivery when debug is disabled, keeping cells and mailboxes exclusively owned by the executor (#234). Initial count, duplicate count, and immediate unsubscribe ordering remain verified by existing §11 tests.

**`run_one` rustdoc.** Document the `false` case on `ActorSystem::run_one` and `WeakActorSystem::run_one` as: `"Returns false if this call delivered neither a normal message nor an envelope."` Keep the existing example where `pre_start` queues a notice after the initial poll so call 1 returns `false` and call 2 returns `true`.

### `fix7` (Debug emission design chosen by prototyping)

**Adopt Option A.** On receiving `Register`, the unsubscriber snapshots the `Debug` recipients, releases the executor borrow, sends to each recipient in order, and applies `watch` after the last send. Full-unsubscribe `Unregister` likewise emits before calling `unwatch`. Subsequent notices for the same unsubscriber wait until the preceding notice's watch update finishes, while notices for other unsubscribers and normal messages can still be delivered in the meantime. This preserves the receive and emit order of Pekko v2.0.0's dedicated actor (`EventStreamUnsubscriber.scala:39-57,83-90`) in a manually driven Rust system.

The alternative compared snapshotted recipients on receive, applied `watch` on that turn, and sent after releasing the borrow. While the default stream kept working after a subscriber panicked, pausing the first `Register`'s callback allowed the same subscriber to receive `unwatching` before `watching`. Also, if the first of 3 recipients panicked, re-draining delivered only 1 message. Recipient snapshotting time and recipient send time must stay distinct.

Workspace test results on the prototypes: Option A passed 1,865 tests; Option C passed 1,860 and failed 5 (2 ignored in both). Temporary tests including shutdown cases passed 7/7 on Option A and 3/7 on Option C. Median time to drain 100,000 messages with debug disabled (normal delivery / registration notice): baseline `7.812` / `9.349` ms, Option A `6.993` / `9.333` ms (9 samples each).

#### Handoff to muse

1. Only when debug is enabled, associate an in-flight unsubscriber with its pending watch update, unsent recipients, and a FIFO of trailing notices. `Register` always emits (including initial and duplicate registrations); `Unregister` does nothing if subscriptions remain when processed. When debug is disabled, complete `watch`/`unwatch` during normal notice delivery.
2. Pop one recipient, release the bus, recipient list, and executor locks, and call the existing `tell`. An active-send guard holds a weak reference to the dispatcher. If a subscriber unwinds, propagate the original panic to the caller while the guard pushes a resumption task for the remaining recipients (or just the final watch update) to the front of the dispatcher queue. Do not retry the failing recipient. A closed dispatcher rejects the task and drops it and its references.
3. When all sends return normally, borrow the executor once without blocking and finish the watch update in the same call, rechecking subscription state at apply time (discard if already terminated). If another driver already holds the borrow, defer completion via the guard; the emitting drain returns there, and the next driver completes it. Weak entry points retain the initially upgraded executor across the call and return if a subsequent drain borrow contends. Keep initial-borrow semantics unchanged and share termination/unwind handling with `lend`.
4. On completion, push the trailing FIFO back onto the front of the manual queue in reverse order so those notices run ahead of notices already polled from the boundary and waiting in the manual queue. Always deferring normal completion into a separate task introduces an extra poll, which broke `EventStreamSpec` auto-removal in prototyping, so complete inline whenever the borrow succeeds.
5. `stop_all` immediately drops waiting `Envelope`s and unsent recipients and closes the dispatcher. Even if an in-flight callback returns afterward, completion must not reopen the queue. Recipient ownership lasts only while emitting; cell and mailbox ownership stays per #234. Normal delivery and debug-disabled notices incur zero pending-emit lookups, recipient allocations, or extra `Arc` clones.
6. `run_one` counts delivering a `Register`/`Unregister` as one delivery. A turn that only defers a notice for an already-emitting unsubscriber tries other ready work. Flushing deferred internal work alone does not return `true`. Both strong and weak entry points must allow a synchronous handler during emission to use the same system.

#### Handoff to the test author

| Fixed input | Observed output |
| --- | --- |
| Pause `G`'s `watching`, register `A` and step, enqueue a normal message and `B`'s registration and step, release `G` and drain | Same subscriber receives `G` -> `A` -> `B` once each |
| While a separate `debug = true` stream is paused, register on the default stream, drain, stop target, and re-drain | Before resuming emission, explicit unsubscribe on the default stream returns `false` |
| Panic from `61b9245`, and 3 recipients on the same stream where the first panics once | Original panic propagates; re-draining delivers to the remaining 2 recipients, and stopping the target auto-removes it |
| During the first emission, pause a second driver inside a normal-message reply handler; release the first first | Weak `run_one` and `run_until_idle` return; after releasing the second and re-draining, watching and auto-removal take effect |
| While an emit request is popped, enqueue a trailing `Envelope` for the same unsubscriber and call `stop_all` | Before resuming the emitter, weak refs to the sender held only by that `Envelope` can no longer upgrade; subsequent `step` returns `false`. Also verify sender release for notices from another bus |
| While the emitter is paused, step a trailing `Register` and call public `terminate` | Both weak `run_one` and `run_until_idle` return after release, trailing `watching` count is `0`, and the next `step` returns `false` |

Preserve `4d9893a` re-subscription, `Register`/full-unsubscribe ordering, dropping both weak entry points, and both guardian watch cases. In addition to `system_start` re-entrancy, initial registration, duplicates, and `step` boundaries, include `event_stream_spec` auto-removal on stop as an acceptance criterion for emission order.
