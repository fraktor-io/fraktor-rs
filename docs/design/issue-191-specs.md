# Design: #191 actor DeadLetterSuspension and DeadLetterSupression

English | [日本語](./issue-191-specs.ja.md)

This document records the design for [Issue #191](https://github.com/fraktor-io/fraktor-rs/issues/191). It covers porting `DeadLetterSuspensionSpec` and `DeadLetterSupressionSpec` from Apache Pekko v2.0.0 (commit `9fbd2283b1cf701c90a1223bf621942c191db61f`) `actor-tests` to Rust and turning both target ledger nodes green. `ConsistencySpec` was removed from this issue by owner decision (2026-11-26). See §1 for the background.

This document records Phase 1 (design). Phase 2 (implementation) proceeds from red to green after design review passes, and updates the ledger.

The workflow follows `docs/guides/porting-rules.md`, and the document layout follows [issue-177-frequency-sketch.md](issue-177-frequency-sketch.md) from [PR #205](https://github.com/fraktor-io/fraktor-rs/pull/205). Each ledger node maps to one test file, with a header comment citing the upstream Pekko v2.0.0 file path.

The upstream spelling is `DeadLetterSupressionSpec` (not `Suppression`), and the ledger ID uses the same spelling. The ported file name and node ID preserve that upstream spelling.

## 1. What to port

### Case count recount

We recounted `" in {"` occurrences in upstream. `DeadLetterSuspensionSpec` matches the ledger estimate. `DeadLetterSupressionSpec` has a ledger estimate of 0, while the recount is 2, matching the issue estimate (2). The ledger estimate of 0 is wrong, so Phase 2 will record `cases.total: 2` when updating the ledger. `ConsistencySpec` has a recount of 1, and it was removed from this issue (see below).

| Upstream file | Estimate (issue / ledger) | Recount | Breakdown |
|:---|---:|---:|:---|
| `actor-tests/src/test/scala/org/apache/pekko/actor/DeadLetterSuspensionSpec.scala` | 1 / 1 | **1** | One case covers counts 1 to 4, suspension, resume, and counter reset |
| `actor-tests/src/test/scala/org/apache/pekko/actor/DeadLetterSupressionSpec.scala` | 2 / 0 | **2** | Two cases: recipient is a stopped actor, and recipient is `system.deadLetters` |
| Total | 3 | **3** | |

The two target ledger nodes are both `status: unported` and `triage.kind: pending`:

- `actor-tests/src/test/scala/org/apache/pekko/actor/DeadLetterSuspensionSpec.scala`
- `actor-tests/src/test/scala/org/apache/pekko/actor/DeadLetterSupressionSpec.scala`

### Why ConsistencySpec was removed from this issue

By owner decision (2026-11-26), `ConsistencySpec` (recount 1) is removed from this issue and deferred as unported. It is not excluded. It moved to [#235](https://github.com/fraktor-io/fraktor-rs/issues/235), scheduled after the multi-threaded executor design in [#234](https://github.com/fraktor-io/fraktor-rs/issues/234). The current `fraktor-rs` architecture cannot verify the property that `ConsistencySpec` tests, namely that actors inside one system execute concurrently on two or more threads with a consistent view of state. `ActorSystem` uses one shard per executor, the executor lives behind `Rc<RefCell<Executor>>`, and the event stream holds `Rc<RefCell<StreamSetup>>`, so the system is neither `Send` nor `Sync` (a re-review prototype of `assert_send::<ActorSystem>()` failed with 3 `E0277` errors). No multi-threaded executor exists, and `Executor` is `pub(crate)`, so tests cannot construct one either. Creating one system per thread does not run actors concurrently inside a single system. This PR leaves the `ConsistencySpec` ledger node `unported` and omits it from this design. Design material such as deriving the actor count from the upstream formula will be used in #235.

### Mapping: DeadLetterSuspensionSpec (1 case)

Target file: `crates/actor/bundle/tests/dead_letter_suspension_spec.rs`.

| # | Upstream case | Rust test name | Port / Skip |
|:---:|:---|:---|:---|
| 1 | must suspend dead-letters logging when reaching 'pekko.log-dead-letters', and then re-enable | `suspends_dead_letter_logging_at_the_limit_and_re_enables_after_the_suspend_duration` | Port (adapted shape; see §2.3 and §6) |

The single case consists of seven steps, ported in upstream order within one test:

1. Sending to a stopped actor produces an Info log with count 1 (`was not delivered`).
2. Sending to an actor that publishes `Dropped` itself produces an Info log with count 2 (`was dropped. Don't like numbers`).
3. Sending to an actor that calls `unhandled(n)` produces an Info log with count 3 (`was unhandled`).
4. Sending to a stopped actor produces an Info log with count 4 with the suffix `no more dead letters will be logged in next [2.000 s]`. Duration formatting follows upstream `PrettyDuration.pretty` (`%.4g` with unit abbreviation), not `2 seconds` (§2.3). This hits the configured limit of 4 and enters the suspended state.
5. Two messages sent while suspended (5 to the stopped actor, 6 to `Dropping`) produce no logs, while the counter still advances.
6. After the 2-second suspend duration elapses, sending 7 to the stopped actor produces an Info log with the suffix `of which 2 were not logged. The counter will be reset now`. The counter resets.
7. Sending 8 to the stopped actor produces an Info log with count 1.

Two details change shape. First, upstream constructs the system from a config string (`pekko.log-dead-letters = 4`, `pekko.log-dead-letters-suspend-duration = 2s`), whereas `fraktor-rs` `FraktorSpec` has no config-string constructor (as noted at the top of `fraktor_spec.rs`, config constructors are not ported). The port passes settings programmatically via `DeadLetterSettings` (§2.3). Second, upstream sleeps in real time with `Thread.sleep(2050)`, whereas the port installs a manual `Clock` via `ActorSystem::set_clock` (§2.3) and advances past the suspend deadline in the test with no real-time sleep.

Upstream log text uses `java.lang.Integer` as the message type name. The port uses the Rust type name `i32` (§2.3). Because the test checks log prefixes including the type name, this difference appears in the test expectation.

### Mapping: DeadLetterSupressionSpec (2 cases)

Target file: `crates/actor/bundle/tests/dead_letter_supression_spec.rs`.

| # | Upstream case | Rust test name | Port / Skip |
|:---:|:---|:---|:---|
| 1 | must suppress message from default dead-letters logging (sent to dead: `<stopped actor>`) | `suppresses_messages_sent_to_a_dead_actor` | Port, including the second half via `ActorSelection` (§2.5) |
| 2 | must suppress message from default dead-letters logging (sent to dead: `<deadLetters>`) | `suppresses_messages_sent_to_dead_letters` | Port, including the second half via `ActorSelection` (§2.5) |

Both cases subscribe three probes to the event stream (`DeadLetter`, `SuppressedDeadLetter`, and `AllDeadLetters`), send a suppressed message (`SuppressedMsg` marked with `DeadLetterSuppression`) and a normal message (`NormalMsg`), and check the routing:

- Normal messages arrive as `DeadLetter` at the `DeadLetter` and `AllDeadLetters` subscribers, and not at the `SuppressedDeadLetter` subscriber.
- Suppressed messages arrive as `SuppressedDeadLetter` whose recipient is the ref that handled the dead letter rather than the original recipient (§2.2). For a stopped actor or `deadLetters`, the handling ref is `deadLetters`, so the recipient is `system.deadLetters`. They arrive at the `SuppressedDeadLetter` and `AllDeadLetters` subscribers, and not at the `DeadLetter` subscriber.
- The `AllDeadLetters` subscriber receives the suppressed message first and the normal message second, matching send order.
- Suppressed messages do not appear in default dead-letter logs. The listener enforces this by excluding suppressed messages from counting (§2.3; this also affects `DeadLetterSuspensionSpec`).

Case 1 and Case 2 differ only in the target recipient. Case 1 sends to a stopped actor, and Case 2 sends directly to `system.deadLetters`. In Case 2, the `DeadLetter` recipient is `system.deadLetters` itself.

The second half via `ActorSelection` compares differently between the two cases. In Case 1, the recipient cannot be equated with the original actor, so the test checks only the message (upstream `:68-70`). In Case 2, selecting `system.deadLetters` resolves to the `deadLetters` ref itself, so the test checks the full `DeadLetter(NormalMsg, testActor, system.deadLetters)` including the recipient (upstream `:103-104`). The port preserves this difference, which requires §2.5 resolution to include function refs such as `deadLetters` (H2).

No cases are skipped (all cases are ported). As recommended in design review, `ActorSelection` is included in this issue (§2.5); without it, neither node can turn green.

## 2. Existing implementation and additions

### 2.0 Inventory of existing code

Searching `crates/` for `DeadLetter`, `SuppressedDeadLetter`, `AllDeadLetters`, `Dropped`, `DeadLetterSuppression`, `DeadLetterListener`, `log-dead-letters`, and `ActorSelection` yielded the following results:

| Item | Present? | Evidence |
|:---|:---|:---|
| `ActorSystem::dead_letters()` (target handle) | Yes | `create_dead_letters` in `kernel/executor/executor_value.rs` creates a function ref at `/deadLetters` under root. Its handler silently drops incoming messages. |
| Delivery to a stopped actor | Yes (no dead letter emitted) | `Executor::deliver` returns silently when the target cell is absent. No `DeadLetter` publication exists. |
| Forwarding stash and queued leftovers to dead letters | Yes (unwrapped) | `stash_to_dead_letters` and `queued_to_dead_letters` forward raw messages to `dead_letters` while preserving the original sender. Upstream wraps them in `DeadLetter(msg, sender, original_recipient)` (`Mailboxes.scala:71`) to preserve the recipient. The port switches to wrapping (M3, §2.2). |
| `UnhandledMessage` | Yes | `kernel/actor/unhandled_message.rs`. `Executor::publish_unhandled` publishes to the event stream. In upstream, `UnhandledMessage` is also an `AllDeadLetters` subtype counted by dead-letter logging, which is not yet wired here. |
| `Dropped` | No | Type does not exist. In upstream `DeadLetterSuspensionSpec`, an actor publishes it directly, so adding the type suffices here. |
| `DeadLetter`, `SuppressedDeadLetter`, `AllDeadLetters` | No | Types do not exist. |
| `DeadLetterSuppression` (suppression marker) | No | Type does not exist. |
| `DeadLetterListener` (counting, suspension, Info logging) | No | Neither the type, the settings (`log-dead-letters`, etc.), nor Info log formatting exist. |
| Event stream subscription and publication | Yes | `kernel/event/event_stream.rs`. Channels use `EventClass::of::<T>()` and support `declare_subclass::<Child, Parent>()`. `Logging::Info` already exists. |
| Clock port | Yes | `Clock` (monotonic time) in `kernel/clock.rs`. Installed via `ActorSystem::set_clock`, with manual test clocks already used in testkit (`ManualScheduler` and per-spec `TestClock`). |
| Testkit | Yes (`EventFilter` lacks Info and prefix match) | `TestKit` (`TestProbe` equivalent), `expect_msg`, `expect_no_message`, `watch`, `expect_terminated`, and `TestActors::echo_actor_props` exist. `EventFilter` only supports Error and Warning, lacks `info` and `start` prefix matching, and `intercept` reads `event_sink` rather than the event stream (M5). We add the needed helpers to testkit (§2.3). |
| `ActorSelection` | No | Neither the type, `ActorSystem::actor_selection`, nor path resolution exist (§2.5). |
| Dispatcher, thread pool, config strings | No | Out of scope for this issue. |

Core work in this issue therefore adds dead-letter creation, routing, log counting, and suspension. Existing public API changes are limited to adding `ActorSelection` and changing the `deadLetters` handle from silent drop to publication.

### 2.1 Dead-letter event types

Following `unhandled_message.rs`, new types live under `kernel/actor/`:

| File | Contents |
|:---|:---|
| `crates/actor/bundle/src/kernel/actor/dead_letter.rs` | `DeadLetter` |
| `crates/actor/bundle/src/kernel/actor/suppressed_dead_letter.rs` | `SuppressedDeadLetter` |
| `crates/actor/bundle/src/kernel/actor/dropped.rs` | `Dropped` |
| `crates/actor/bundle/src/kernel/actor/all_dead_letters.rs` | `AllDeadLetters` (channel marker ZST) and `AnyDeadLetter` (inspection enum) |
| `crates/actor/bundle/src/kernel/actor/dead_letters_shared.rs` | `DeadLettersShared` (state shared between handler and executor; H3, §2.2) |
| `crates/actor/bundle/src/kernel/actor/dead_letter_suppression.rs` | `DeadLetterSuppression` (marker trait) and registration |
| `crates/actor/bundle/src/kernel/event/dead_letter_listener.rs` | `DeadLetterListener` (§2.3) |
| `crates/actor/bundle/src/kernel/actor_system/dead_letter_settings.rs` | `DeadLetterSettings` and `DeadLetterLogLimit` (§2.3) |

Public API outline (key signatures only):

```rust
pub struct DeadLetter { /* message: Message, sender: ActorRef, recipient: ActorRef */ }
impl DeadLetter {
  pub fn new<M: Any + Send + Sync>(message: M, sender: ActorRef, recipient: ActorRef) -> Self;
  pub fn message(&self) -> &Message;
  pub fn sender(&self) -> &ActorRef;
  pub fn recipient(&self) -> &ActorRef;
}
// SuppressedDeadLetter has the same shape. Dropped adds reason: String.
// Because fraktor-rs has no noSender, the senderless Dropped form
// (upstream Dropped.apply(message, reason, recipient)) sets sender to deadLetters (L5).
pub struct Dropped { /* message, reason: String, sender, recipient */ }

pub struct AllDeadLetters; // Channel marker ZST only. Never published as a value.

pub enum AnyDeadLetter<'a> {
  Dead(&'a DeadLetter),
  Suppressed(&'a SuppressedDeadLetter),
  Dropped(&'a Dropped),
  Unhandled(&'a UnhandledMessage),
}
impl<'a> AnyDeadLetter<'a> {
  pub fn from_message(message: &'a Message) -> Option<Self>;
  pub fn message(&self) -> &Message;
  pub fn sender(&self) -> &ActorRef;
  pub fn recipient(&self) -> &ActorRef;
}
```

`AllDeadLetters` subscription uses the existing event-stream hierarchy. `AllDeadLetters` acts as the parent channel marker, and system creation registers four subclass edges such as `declare_subclass::<DeadLetter, AllDeadLetters>()` regardless of whether the listener is started (because `DeadLetterSupressionSpec` subscribes to `AllDeadLetters` without starting the listener). Subscribers register with `EventClass::of::<AllDeadLetters>()` and dispatch incoming `Message` values via `AnyDeadLetter::from_message`.

Because `Message` does not implement `PartialEq<Message>`, tests compare `DeadLetter` values by downcasting the payload to its original type and comparing message, sender, and recipient field by field (L5).

Design review (M4 and Discussion Point 1) rejected the earlier same-named trait design. A struct and trait with the same name trigger `E0428`, `dyn AllDeadLetters` violates the `Sized` bound of `EventClass::of` (`E0277`), and a type-erased `Message` cannot yield `&dyn Trait`. Keeping the marker struct for channels and adding the `AnyDeadLetter` enum for readers avoids these issues. Publishing an enum directly was also rejected because it breaks per-type channels such as probes subscribing only to `DeadLetter`.

### 2.2 Dead-letter creation and routing

Dead letters originate in three places, all converging on event-stream publication:

1. **Delivery to a stopped (non-existent) actor.** When `Executor::deliver` cannot find the target cell, it currently drops the message silently. Unless the recipient is `deadLetters` itself, it now publishes according to the routing rules. However, **if the message is itself a `DeadLetter`, drop it without publishing** (H1). This matches upstream `dispatch/Mailboxes.scala:69-71` (`case _: DeadLetter => // actor subscribing to DeadLetter, drop it`). Without this rule, a stopped actor still subscribed to `DeadLetter` would cause an infinite loop where `run_until_idle` never returns.
2. **Delivery to the `deadLetters` handle.** Change the handler from a no-op to publishing under the routing rules. If the incoming message is a `DeadLetter`, **publish it as-is while preserving its recipient** unless special handling applies for a suppressed inner payload (M3; matches upstream `DeadLetterActorRef.!`: `case d: DeadLetter => if (!specialHandle(...)) eventStream.publish(d)`). Update stash and queue draining to wrap messages in `DeadLetter(message, sender, original_recipient)` before sending to `deadLetters`, since forwarding raw messages loses the original recipient.
3. **`Dropped` published by an actor and `UnhandledMessage` from `publish_unhandled`.** Both already go to the event stream, so their producers stay unchanged and the listener counts them (§2.3).

Shared state between the handler and executor (H3): the `deadLetters` handler runs synchronously while the executor is borrowed (`FunctionBoundary::post` invokes it inline, and `run_until_idle` holds `executor.borrow_mut()` during delivery). Borrowing the executor or `ActorSystem` inside the handler would panic with a double borrow, and capturing `Rc<RefCell<_>>` violates the `Send + Sync + 'static` bound on `function_ref` (`E0277`). All state required by the handler therefore lives in `DeadLettersShared`:

```rust
pub(crate) struct DeadLettersShared {
  bus: spin::Mutex<Option<EventStreamBusWeak>>,   // Populated after system creation
  suppression: spin::Mutex<BTreeSet<TypeId>>,      // §2.2 registry (alloc lacks HashSet; re-review Low 3)
  self_ref: spin::Mutex<Option<ActorRef>>,         // deadLetters itself; populated after creation
  clock: spin::Mutex<Option<Arc<dyn Clock>>>,      // Captured when listener starts
  terminating: AtomicBool,                         // Currently always false (§2.3)
}
```

`Executor::new` creates `DeadLettersShared` and shares it via `Arc` between the handler and the executor. Because the `deadLetters` handle is created before the event stream (`executor_value.rs:163-191`), `bus` and `self_ref` are filled once system construction finishes. Deliveries before that point are dropped as before.

Routing rules (matching observable behavior of upstream `EmptyLocalActorRef`, `DeadLetterActorRef.specialHandle`, and `Mailboxes.scala`):

- If the message is `DeadLetter` and the target is a stopped actor, drop it (H1).
- If the message is suppressed, publish `SuppressedDeadLetter(message, sender, handling_ref)` (M1). The recipient is the ref that handled the dead letter: `system.deadLetters` when handled by `deadLetters` (stopped actor or direct send to `deadLetters`), or the empty ref when handled by an empty ref for an unresolved selection path.
- Otherwise, publish `DeadLetter(message, sender, recipient)` with the original recipient. A `DeadLetter` arriving on path 2 is published as-is with its recipient preserved.
- If a `DeadLetter` wraps a suppressed inner payload, do not publish the `DeadLetter`; publish `SuppressedDeadLetter` for the inner payload using the inner sender.
- If the sender is `deadLetters` itself, keep `deadLetters` as the sender. Because `fraktor-rs` `tell` always passes an explicit sender handle, there is no `noSender` substitution branch.

Public API:

```rust
pub trait DeadLetterSuppression: Any + Send + Sync {}
// Attach the marker via trait impl, e.g. impl DeadLetterSuppression for SuppressedMsg {}
```

Because `Message` is a type-erased `Arc<dyn Any + Send + Sync>`, Rust cannot check trait membership at runtime. Suppression therefore uses explicit registration stored in `DeadLettersShared` (H3), called by tests and users:

```rust
impl ActorSystem {
  pub fn register_dead_letter_suppression<T: DeadLetterSuppression>(&self);
}
```

This matches the precedent of `EventStream::declare_subclass` (declaring runtime relationships in Rust) and follows design review Discussion Point 2. The `T: DeadLetterSuppression` bound ensures only marked types can be registered; forgetting to register behaves the same as omitting the marker. Storing a flag inside `Message` was rejected because every send path (forwarding, selection, `forward`) would have to propagate it. Unregistered types are treated as normal messages.

The kernel registers its own suppressed messages by default during system creation (M2):

- `Terminated` (registered by type). Without this, every DeathWatch notification forwarded by `queued_to_dead_letters` to `deadLetters` would be counted and logged.
- String control messages `"PoisonPill"` and `"Kill"`. In `fraktor-rs`, these are `&'static str` values rather than distinct types (`executor_value.rs:61-62`). Registering `&str` by type would suppress ordinary strings like `"done"`, so these two are matched **by value** (suppressed only when the payload is `&str` equal to `"PoisonPill"` or `"Kill"`).

### 2.3 DeadLetterListener and settings

Upstream `pekko.event.DeadLetterListener` is an actor that subscribes to `DeadLetter`, `Dropped`, and `UnhandledMessage` on the event stream, tracks count, limit, and suspension, and publishes `Logging::Info` to the event stream. The port implements it not as an actor, but as a function ref created by `EventStream` startup (following `start_unsubscriber` and `start_unhandled_message_forwarder`). Its state lives in `Arc<spin::Mutex<DeadLetterListener>>` (H3, since `Rc<RefCell<_>>` fails `Send + Sync` with `E0277`). The listener never borrows the executor; it captures its clock, event-stream bus, event sink, and termination flag on startup (re-review Low 4: also capture the sink so Info reaches it).

Settings are passed by value in a single startup call (L7, preventing post-start changes to settings or clock from silently failing to take effect):

```rust
pub enum DeadLetterLogLimit { Off, Count(NonZeroU32), Unlimited }
pub struct DeadLetterSettings {
  pub limit: DeadLetterLogLimit,          // pekko.log-dead-letters; default Count(10)
  pub suspend_duration: Option<Duration>, // pekko.log-dead-letters-suspend-duration; default Some(5 min), None = infinite
  pub during_shutdown: bool,              // pekko.log-dead-letters-during-shutdown; default false
}
impl ActorSystem {
  pub fn start_dead_letter_listener(&self, settings: DeadLetterSettings);
}
```

Limit edge values match upstream (L4): `0` maps to `Off` (do not create the listener), `Int.MaxValue` maps to `Unlimited` (always log), and positive values map to `Count(NonZeroU32)`. Using `NonZeroU32` prevents `Count(0)` from meaning "log forever without suspending", which does not exist in upstream. The default suspend duration is 5 minutes (L2; upstream `reference.conf`: `pekko.log-dead-letters-suspend-duration = 5 minutes`).

Upstream starts the listener automatically during `ActorSystem` startup when `LogDeadLetters > 0`. To avoid altering the system creation path, the port uses an explicit startup call (recommended in design review Discussion Point 3). Startup captures the `Clock`, the `deadLetters` ref, and the termination flag. Because `FraktorSpec` has no config-string constructor, tests call `start_dead_letter_listener(settings)` once before spawning actors.

Info delivery (M5): testkit `EventFilter::intercept` reads `event_sink`, not the event stream. Following `publish_child_failure` and `publish_unhandled`, the listener publishes Info events to both the event stream and the event sink. We also add `EventFilter::info()` and `start` prefix matching to testkit (`crates/actor-testkit/bundle/src/event_filter/`), letting `DeadLetterSuspensionSpec` keep its upstream structure.

The state machine mirrors upstream `DeadLetterListener` directly:

- States are `Logging` and `Suspended { deadline }`, with counter `count: u32`.
- Suppression applies at two layers. First, routing (§2.2) turns suppressed messages into `SuppressedDeadLetter`, which the listener does not subscribe to. Second, upstream `isWrappedSuppressed` (L3) checks whether `d.message` is a `WrappedMessage` whose inner payload is suppressed, while still counting a `DeadLetter` whose direct payload is suppressed. In the port, wrapping corresponds to a payload that is itself a wrapper type such as `DeadLetter`: if its inner payload is suppressed, do not count it; if a `DeadLetter` directly contains a suppressed payload (never produced by routing, only by manual publish), count it and pin that rule in a unit test. Shutdown suppression is **not ported** (Discussion Point 8): the setting field is stored, but no check is run, because upstream checks coordinated shutdown rather than `Executor::is_terminated` and reading executor state would also risk double-borrowing.
- On receiving in `Logging`: increment `count` (wrapping back to 1 at `u32::MAX`, matching upstream `Int.MaxValue` wrapping to 1 and logging Info). If `limit` is `Count(n)` and `count == n`, log with the suspension suffix and transition to `Suspended`. When `suspend_duration` is `None` (infinite), upstream uses `receiveWithMaxCountLogging` and stops the listener at the limit; the port uses an infinite deadline in `Suspended` so it never resumes, producing the same observation. For `Unlimited`, always log without the suspension suffix.
- On receiving in `Suspended`: increment `count`. If the deadline has passed, log that message with the suffix `of which <count - limit - 1> were not logged. The counter will be reset now`, reset `count` to 0, and return to `Logging`. The deadline check is strict (`now > deadline`): arriving at the exact deadline does not resume (matching upstream `Deadline.isOverdue`).
- Logging publishes `Info::new(recipient.path, log_class, text)` to the event stream, keeping upstream `logDeadLetter` formatting:

```text
Message [<type_name>] from <sender> to <recipient> was not delivered. [<count>] dead letters encountered<doneMsg>. If this is not an expected behavior then <recipient> may have terminated unexpectedly. This logging can be turned off or adjusted with configuration settings 'pekko.log-dead-letters' and 'pekko.log-dead-letters-during-shutdown'.
Message [<type_name>] to <recipient> was dropped. <reason>. [<count>] dead letters encountered<doneMsg>. …
Message [<type_name>] from <sender> to <recipient> was unhandled. [<count>] dead letters encountered<doneMsg>. …
```

Omitting `from` when the sender is not a real actor (i.e. `deadLetters` itself) follows upstream `isReal`. Both `<sender>` and `<recipient>` format as path strings (`ref.path().to_string()`), not `ActorRef`'s `Debug` output `ActorRef(id, generation n)` (L5). Using `i32` as the type name is acceptable (Discussion Point 4), and tests build expectations with `core::any::type_name::<i32>()` instead of hardcoded strings. Type-name extraction uses a private trait inside `Message` (L8):

```rust
// Private trait inside crates/actor/bundle/src/kernel/message/message_value.rs
trait Payload: Any + Send + Sync { fn type_name(&self) -> &'static str; }
impl<T: Any + Send + Sync> Payload for T { fn type_name(&self) -> &'static str { core::any::type_name::<T>() } }
// Message holds Arc<dyn Payload> and adds pub(crate) fn payload_type_name(&self) -> &'static str
```

`dyn Any` cannot expose a type name directly, and this approach adds no per-message fields. For wrapped messages, matching upstream `WrappedMessage.unwrap`, the primary type name comes from recursively unwrapping to the innermost type, with `wrapped in [<wrapper_type_name>]` appended (L3).

Duration formatting in the suspension suffix follows upstream `PrettyDuration.pretty` (`%.4g` with unit abbreviation, such as `[2.000 s]` for 2 seconds; L1). Because no duration formatter exists in the crate yet, we add a small `no_std` formatter inside the listener module (`dead_letter_listener/pretty_duration.rs`), to be consolidated once #186 lands `kernel::pretty_duration` on `main`.

Deadlines read from the `Clock` port. At startup, the listener captures the system's installed clock. If none is installed, it falls back to the shard boundary's `monotonic_time`, matching `Executor::now()` (re-review Low 4). Tests install a manual clock via `ActorSystem::set_clock` before starting the listener and advance it to trigger resumption.

### 2.4 Core changes for ConsistencySpec

Removed from this issue (§1); no core design is included here. Material moves to [#235](https://github.com/fraktor-io/fraktor-rs/issues/235).

### 2.5 Minimal ActorSelection implementation

Both cases of `DeadLetterSupressionSpec` use `system.actorSelection(deadActor.path) ! msg` in their second half. Because `fraktor-rs` has no selection mechanism yet, we add a minimal implementation:

```rust
pub struct ActorSelection { /* boundary Arc<dyn ShardBoundary>, carrier ref, path: ActorPath */ }
impl ActorSystem {
  pub fn actor_selection(&self, path: &ActorPath) -> ActorSelection;
}
impl ActorSelection {
  pub fn tell<M: Any + Send + Sync>(&self, message: M, sender: ActorRef);
}
```

Following design review Discussion Point 6, `tell` does not borrow the executor synchronously. Instead, it posts an internal envelope (`ActorSelectionMessage { path, message, sender }`) to the system boundary, and **the executor resolves the path during delivery** (matching Pekko `ActorSelectionMessage` and `deliverSelection`). At construction, `ActorSelection` captures `Arc<dyn ShardBoundary>` and the carrier ref so `tell` only posts to the boundary (re-review Low 2). Holding `WeakActorSystem` was rejected because `upgrade().borrow_mut()` would double-borrow when called from `receive` and make `ActorSelection` `!Send`.

Resolution rules are scoped to what this issue's cases require:

- Resolution searches both the cell table and the function-ref table (H2). Because `deadLetters` is a function ref, selecting `/deadLetters` resolves directly to the `deadLetters` ref, enabling full recipient comparison in Case 2.
- If the path points to a live actor, deliver normally to that actor.
- If the path points to a stopped actor or does not exist, treat the target as an empty ref with that path and publish via §2.2 routing rules, setting `recipient` to that empty ref. This is why Case 1 checks only the message in its second half while Case 2 checks the recipient as well.
- Wildcard selections, relative selections from an anchor, and `Identify` responses are not implemented because no case uses them. This does not count as skipping a case (all cases are ported).

`ActorSelection` lives in `crates/actor/bundle/src/kernel/actor_selection.rs`, and `Executor::deliver` handles selection envelopes. The ledger includes `ActorSelectionSpec` (estimate 28, unported), for which this minimal implementation serves as a foundation.

### 2.6 no_std

All newly added types and the listener use only `core` and `alloc`: `alloc::{string::String, vec::Vec, sync::Arc, collections::BTreeMap}`, `core::{any::TypeId, time::Duration, sync::atomic::AtomicBool}`, the existing `spin::Mutex` dependency (`no_std`), and the existing `Clock` port. Only tests (manual clock) require `std`; no new module imports `std`. As before, the crate as a whole is not `#![no_std]`.

## 3. Properties to preserve (invariants)

### Dead-letter creation and routing

| ID | Invariant |
|:---|:---|
| D1 | One normal message sent to a stopped actor publishes exactly one `DeadLetter(message, sender, that_actor)`, never zero and never two. "Stopped actor" here means a cell actor only; a stopped function ref closes its boundary and `post` silently drops messages rather than creating dead letters (re-review Low 7). Note (added in #192): this applies only to top-level function refs created via `ActorSystem::function_ref`; a `FunctionRef` created via `add_function_ref` produces a dead letter in #192 (matching upstream `deadLetterMessageHandler`, where the closed boundary forwards the raw message to `deadLetters` so the recipient is `deadLetters` itself). This guarantee applies only to normal messages while the system is running and `deadLetters` is open. Messages sent after `ActorSystem::terminate()` are outside scope; suppressed messages follow D2; messages that are already `DeadLetter` or `SuppressedDeadLetter` are dropped by the closed boundary. |
| D2 | One suppressed message publishes exactly one `SuppressedDeadLetter(message, sender, handling_ref)` and zero `DeadLetter` events. The recipient is the handling ref: `system.deadLetters` when handled by `deadLetters`, or the empty ref when handled by an empty ref (M1). |
| D3 | A `DeadLetter` sent to `deadLetters` is published with its recipient intact unless special handling applies. If its inner payload is suppressed, the `DeadLetter` is not published and D2 applies to the inner payload. |
| D4 | `AllDeadLetters` subscribers receive both D1 and D2 events in send order. `DeadLetter` subscribers do not receive D2, and `SuppressedDeadLetter` subscribers do not receive D1. |
| D5 | Delivery to a live actor creates zero dead letters. Stash and queue draining wraps each message in `DeadLetter`, producing exactly one dead letter per drained message with the original actor as recipient. |
| D6 | Suppression is determined by type (registered `TypeId`), except for string control messages `"PoisonPill"` and `"Kill"`, which are matched by value (M2). Suppression does not depend on any other message content. |
| D7 | A `DeadLetter` addressed to a stopped actor is dropped without publishing. A stopped actor still subscribed to `DeadLetter` does not loop on dead-letter events, so delivery terminates (H1). Scope is limited to dead-letter events; loops caused by a stopped subscriber to listener `Info` events are outside D7 and recorded in §6 (re-review Low 1). |

### DeadLetterListener

| ID | Invariant |
|:---|:---|
| L1 | `count` equals the number of unsuppressed dead letters (`DeadLetter`, `Dropped`, `UnhandledMessage`) received. Suppressed messages and `SuppressedDeadLetter` are not counted. |
| L2 | While in `Logging`, every received dead letter produces an Info log. While in `Suspended`, only the first dead letter after the deadline produces an Info log; all others produce none. |
| L3 | The dead letter that brings `count` to limit `n` is logged with the suspension suffix (`no more dead letters will be logged in next […]`) and transitions immediately to `Suspended`. |
| L4 | The dead letter that resumes from `Suspended` logs the skipped count `count - n - 1`, then resets `count` to 0 and returns to `Logging`. The next dead letter is logged with `count == 1`. |
| L5 | Deadline checking is strict. A dead letter arriving at `now == deadline` does not trigger resumption and only increments `count`. |
| L6 | The count printed in the log text equals `count` after counting that dead letter. The message template (`was not delivered`, `was dropped. <reason>`, `was unhandled`) depends only on the dead-letter variant. |
| L7 | When limit is `Unlimited`, the listener never enters `Suspended`. When limit is `Off`, the listener does not subscribe and produces zero logs. |

### Consistency

Removed from this issue (§1); no invariants listed.

## 4. Property-based testing (PBT)

We add dependency-free PBT using a fixed-seed SplitMix64 generator that drives operation sequences against a simple reference model step by step (following `frequency_sketch_property_test.rs` and #187). Whether to adopt `proptest` is tracked in [#212](https://github.com/fraktor-io/fraktor-rs/issues/212) and not added here. PBT is outside upstream specs and excluded from ledger counts.

| Target | Property | Invariants checked |
|:---|:---|:---|
| Listener state machine | Feed random sequences of dead letters (mixing all 3 variants plus suppressed messages) and random clock advances into a listener with a manual clock, comparing state, `count`, and emitted logs against the model at every step. Limits chosen from 1, 2, 4, and Unlimited; suspend durations chosen from 0, short, and long. | L1 to L6 |
| Routing | Send combinations of recipients (live actor, stopped actor, stopped actor still subscribed to `DeadLetter`, `deadLetters`) and message kinds (normal, suppressed, wrapped in `DeadLetter`), comparing the sequences received by all 3 subscriber types against the model. Also verifies that dead letters to a stopped subscriber do not loop (D7). | D1 to D7 |

## 5. Whether to write Quint specifications

**Write a Quint spec for `DeadLetterListener` suspension. Do not write Quint specs for the other two areas.**

### Write: DeadLetterListener suspension

Suspension is a time-dependent state transition whose failure modes only appear across multi-step traces. Forgetting to reset `count`, counting suppressed messages, logging while suspended, or an off-by-one in the resumed skipped count only exercise a subset of orders in the single fixed `DeadLetterSuspensionSpec` case. In the `FrequencySketch` precedent (#177), a post-reset size bug passed both PBT and upstream cases and was caught only by Quint.

File placement follows design review M6 and Discussion Point 7: the main spec lives where CI checks it on every run, and negative controls live under `docs/design/specs/`:

- Main spec: `crates/actor/kernel/specs/interface/dead_letter_listener_contract.qnt`. Single module defining `invariant` as the conjunction of invariants, with runs named `*Test` (CI rejects files with no runs via `defines no run`). CI runs `scripts/quint-check-specs.sh`, which excludes `docs/design/specs/`.
- Negative controls: `docs/design/specs/dead_letter_listener_test.qnt`. One buggy module per fault with a run using `.expect(not(<invariant>))`, executed via `quint test --main=<bug_module> --match=<run_name> docs/design/specs/dead_letter_listener_test.qnt`. `quint verify` requires Apalache and is not used in CI (`docs/design/quint-in-ci.md`). Seeds cannot be pinned inside a run definition, so pass `--seed` on the CLI when needed and record it in the results (re-review Low 5). Phase 2 reports will include the run output.

Main spec contents:

- State: `mode` (`Logging` or `Suspended`), `count`, `now` (integer ticks), `deadline`, `logged` (length of logged dead-letter sequence and last message kind).
- Transitions: `receiveDeadLetter`, `receiveDropped`, `receiveUnhandled`, `receiveSuppressed`, `tick` (advance `now` by 1). Limit and suspend duration are state variables initialized per run via `initWith(l, d)` and chosen via `nondet` in `init` (re-review Low 5: Quint `const` fails CI with `QNT500 Uninitialized const`; the state-variable prototype exited 0 with 3 passing).
- Invariants: `countIsUnsuppressedSeen` (L1), `noLogWhileSuspended` (L2: `logged` does not grow in `Suspended` before deadline), `suspendAtLimit` (L3), `resumeResetsCount` (L4: immediately after resume, `count == 0` and `mode == Logging`), `deadlineIsStrict` (L5: no resume at `now == deadline`). `invariant` is their conjunction.
- Runs (instances): `limit4Test` (limit 4, duration 2; upstream config), `limit1Test` (limit 1; suspends on first message), `limit2shortTest` (limit 2, duration 0; does not resume until the clock advances by 1 tick, then resumes on the next message; M7), `unlimitedTest` (never suspends).
- Negative controls: `bugNoReset` (omits counter reset on resume), `bugCountsSuppressed` (counts suppressed messages), `bugLogsWhileSuspended` (logs while suspended), `bugResumeAtDeadline` (resumes at `now == deadline`), `bugOffByOneNotLogged` (off-by-one in resumed skipped count). Each verifies that its targeted invariant fails.

Omitted from the model: exact log text strings (the model tracks count and kind only; text is verified by unit tests in §6 and upstream cases), `u32::MAX` wrap-around (unreachable), and shutdown suppression (unused by cases).

### Skip: routing

- **Routing (do not write).** Routing is stateless. Output for a single input is a pure function of message type and recipient, and the §4 model PBT checks all input combinations. No failure mode depends on transition sequences.

Note that "mailbox suspension" mentioned in the prompt does not appear in these three upstream specs. `DeadLetterSuspensionSpec` suspends dead-letter logging, not actor mailbox delivery (Pekko `Mailbox` suspended state), and `fraktor-rs`'s executor has no mailbox suspension state. No Quint spec for mailbox suspension is written in this issue.

## 6. Adversarial inputs

| Target | Input | Potential failure | Verification |
|:---|:---|:---|:---|
| Routing | Sending a `DeadLetter` to `deadLetters` | Overwriting recipient with `deadLetters` diverges from upstream for subscribers and logs | Case 1 and Case 2 selection steps; §4 routing PBT |
| Routing | Stopping an actor while it still subscribes to `DeadLetter` | Dead letters keep being emitted to that actor and delivery never finishes (H1) | D7; §4 routing PBT |
| Routing | A `DeadLetter` wrapping a suppressed payload | Publishing without inspecting the inner payload leaks suppression; conversely, not counting a `DeadLetter` whose direct payload is suppressed diverges from upstream `isWrappedSuppressed` (L3) | Listener unit tests (L1) |
| Routing | Sending a suppressed message to a live actor | Must deliver normally; suppression applies only when a message becomes a dead letter | Included in routing PBT recipients |
| Routing | Dead letter whose sender is `deadLetters` itself | Printing `from` diverges from upstream log format | Listener unit tests (`isReal` rule) |
| Routing | Empty-string or very long string messages | Only type name and recipient path formatting vary; routing stays unchanged | Included in routing PBT inputs |
| Listener | Limit of 1 | Suspends on the very first message with suspension suffix | Quint `limit1`; unit tests |
| Listener | Limit of 0 (`Off`) | Listener does not subscribe; zero counts and zero logs | Unit tests (L7) |
| Listener | Suspend duration of 0 | Without advancing the manual clock, `now == deadline`, so L5 prevents resumption; counter advances while staying `Suspended`. The first message after advancing 1 tick resumes, and the counter resets to 0 (M7) | Quint `limit2shortTest`; PBT duration set |
| Listener | Infinite suspend duration (`None`) | Never resumes; logs nothing after hitting limit | Unit tests |
| Listener | Dead letter arriving at exact deadline | Must not resume (L5); behavior flips between 1 tick before and 1 tick after | Quint `deadlineIsStrict`; PBT advances around deadline |
| Listener | Many dead letters arriving during suspension | Counter increments and resumed skipped count grows; `count - limit - 1` never underflows because resume only occurs after reaching limit | PBT; Quint |
| Listener | Limit is `Unlimited` and an `Info` subscriber stops while subscribed | Listener `Info` becomes `DeadLetter(Info)` to the stopped subscriber, which the listener counts and logs again in a loop (re-review Low 1: prototype hit a 100,000-iteration cap, while `Count(4)` stops in 5). Pekko has the same loop, broken by its default unsubscriber; in `fraktor-rs`, unsubscriber runs only when `start_unsubscriber` is called. Not fixed here; documented outside D7 | Out of scope (documented here) |
| Listener | Counter reaching `u32::MAX` | Upstream wraps `Int.MaxValue` back to 1. The port saturates so resumed skipped count `count - limit - 1` cannot underflow (changed per CodeRabbit review). Not exercised at runtime (requires 2^32 messages) | Out of scope (documented here) |
| Listener | Custom boundary returning no clock and no clock installed | Suspension never lifts, and the listener does not stop, so watchers never receive `Terminated`. Differs from both Pekko modes (resume or stop). Default `ChannelBoundary` provides time and `ActorSystem::set_clock` overrides explicitly. Marked out of scope in re-review (Low 4) and re-re-review (Low 3), and documented in `DeadLetterSettings` rustdoc | Out of scope (documented here) |
| ActorSelection | Selection to a non-existent path | Routed as an empty ref, including long paths or paths with empty segments | Case 1 and Case 2 selection steps |
| ActorSelection | Path containing wildcards | Not implemented in this issue; wildcards act as literal path segments matching no actor | Out of scope (documented here) |

Consecutive wildcard inputs do not apply here because `ActorSelection` wildcards are not implemented in this issue.

## 7. Impact

- **Public API**: Primarily additions: `fraktor_actor::kernel::actor::{DeadLetter, SuppressedDeadLetter, Dropped, AllDeadLetters, AnyDeadLetter, DeadLetterSuppression}`, `kernel::actor_system::{DeadLetterSettings, DeadLetterLogLimit}`, `ActorSystem::{actor_selection, register_dead_letter_suppression, start_dead_letter_listener}`, and `kernel::actor_selection::ActorSelection`. Adds `pub(crate) fn payload_type_name` and private `Payload` trait to `Message` (L8). Adds `EventFilter::info()` and `start` prefix matching to testkit (M5).
- **Behavior changes**: The `deadLetters` handle now publishes to the event stream instead of silently dropping messages. Existing tests that pass `dead_letters()` as a sender are unaffected (using it as sender does not publish). Draining stash and queued messages of a stopped actor now wraps them in `DeadLetter` (M3) and publishes events that were previously unobserved. Systems without subscribers see no effect, while existing tests subscribing to the event stream (such as `event_stream_spec.rs`) may observe dead letters. Phase 2 verifies this via `cargo test --workspace` and reports any failing tests honestly rather than working around them.
- **Ledger**: Phase 2 turns `DeadLetterSuspensionSpec` and `DeadLetterSupressionSpec` green (1/1/1 and 2/2/2, `verified_against: v2.0.0`). `ConsistencySpec` stays `unported` (moved to #235). Regenerate `docs/baseline/v2.0.0-undocumented-nodes.tsv` and create `docs/goals/issue-191-specs.md` in Phase 2.
- **Dependencies**: None added (`spin` is already a dependency).
- **Complexity**: Dead-letter publication is linear in subscriber count; listener processing is constant time per event.

## 8. Review checkpoints (settled in design review)

The initial 8 discussion points received recommendations in PR #230 independent review (2026-11-26, verdict: changes requested), and the owner decided on `ConsistencySpec`. The current design reflects all settled decisions. Re-review checks whether implementation may proceed in this shape.

1. **`AllDeadLetters` (§2.1).** Keep the channel marker struct, drop the trait, and expose `AnyDeadLetter` enum for readers (review Discussion Point 1).
2. **Suppression marker (§2.2).** Use `TypeId` registration. Kernel registers `Terminated` by default, matches string control messages by value, and stores the registry in shared state (review Discussion Point 2).
3. **Listener startup (§2.3).** Combine into a single explicit `start_dead_letter_listener(settings)` call capturing clock, `deadLetters` ref, and termination flag. Register the four `declare_subclass` edges at system creation regardless of listener state (review Discussion Point 3).
4. **Logged type name (§2.3).** `i32` is acceptable. Build expectations with `core::any::type_name::<i32>()` and extract names via private `Payload` trait inside `Message` (review Discussion Point 4).
5. **`ConsistencySpec` (§1).** Removed from this issue by owner decision (2026-11-26) and moved to [#235](https://github.com/fraktor-io/fraktor-rs/issues/235). Remains unported, not excluded.
6. **`ActorSelection` (§2.5).** Included in this issue. `tell` posts a selection envelope resolved during delivery across both cells and function refs (review Discussion Point 6).
7. **Quint (§5).** Scoped to listener suspension. Main spec in single module `crates/actor/kernel/specs/interface/dead_letter_listener_contract.qnt`; negative controls in `docs/design/specs/` (review Discussion Point 7).
8. **Omissions (§2.3, §2.5).** Skip `ActorSelection` wildcards and `Identify`. Leave shutdown suppression unported while keeping the setting field (review Discussion Point 8).

## 9. Responses to design review (PR #230, HEAD c5a102e)

Verdict was "changes requested" (3 High, 8 Medium, 8 Low). All findings were adopted.

| Finding | Action |
|:---|:---|
| H1 (Missing rule to drop `DeadLetter` addressed to a stopped actor) | Fixed. Added drop rule to §2.2 path 1, added D7, and added "stopped actor still subscribed to `DeadLetter`" to routing PBT targets. |
| H2 (Case 2 second half compares recipient as well) | Fixed. Added function refs (including `deadLetters`) to §2.5 resolution and documented per-case comparison differences in §1. |
| H3 (`Rc<RefCell>` and double borrow) | Fixed. Moved state to `DeadLettersShared` (`spin::Mutex` and `AtomicBool`) and listener state to `Arc<spin::Mutex<_>>`. Left shutdown suppression unported. |
| M1 (`SuppressedDeadLetter` recipient) | Fixed. Updated D2 and §2.2 to use the handling ref. |
| M2 (Kernel's own suppressed messages) | Fixed. Documented default registration of `Terminated` and value-based matching for string control messages in §2.2 and updated D6. |
| M3 (Recipient of drained stash and queue) | Fixed. Wrapped forwarded messages in `DeadLetter` and updated path 2 to preserve recipient on publish. |
| M4 (Same-named `AllDeadLetters` trait) | Fixed. Removed trait and used marker struct plus `AnyDeadLetter` enum (Discussion Point 1). |
| M5 (`EventFilter` lacks Info and prefix match) | Fixed. Added testkit extensions and event-sink publication for Info in §2.3 and §7. |
| M6 (Quint placement) | Fixed. Put main spec in single module `crates/actor/kernel/specs/interface/dead_letter_listener_contract.qnt` with `invariant` and `*Test` runs, and documented negative controls and command in §5. |
| M7 (Duration 0 row contradicted L5) | Fixed. Updated §6 so resumption happens on the first message after advancing at least 1 tick, and aligned the Quint run. |
| M8 (`ConsistencySpec` shape change) | Moved to #235 by owner decision (2026-11-26; §1). |
| L1 (Duration formatting) | Fixed. Specified `[2.000 s]` and `%.4g`-style formatting in §2.3. |
| L2 (Default suspend duration) | Fixed. Set default to 5 minutes. |
| L3 (`isWrappedSuppressed` semantics) | Fixed. Aligned §2.3 check with upstream and documented unwrapping plus `wrapped in [..]`. |
| L4 (Limit edge values) | Fixed. Used `NonZeroU32` inside `Count` and documented 0 and max mappings in §2.3. |
| L5 (Formatting and comparison) | Fixed. Used path strings for sender/recipient, documented downcast field-by-field `DeadLetter` comparison and senderless `Dropped` convention in §2.1 and §2.3. |
| L6 (`ActorSelection::tell` double borrow) | Fixed. Posted selection envelope and deferred resolution to delivery. |
| L7 (Separate settings and start) | Fixed. Consolidated into `start_dead_letter_listener(settings)`. |
| L8 (`payload_type_name` implementation) | Fixed. Documented private `Payload` trait inside `Message` in §2.3. |
| Discussion Points 1 to 8 | Adopted all recommendations and summarized settled decisions in §8. |

## 10. Responses to re-review (PR #230, HEAD 02ac72b)

Verdict was "changes requested (only on `ConsistencySpec`)". `DeadLetterSuspensionSpec` and `DeadLetterSupressionSpec` were approved for Phase 2 implementation. `ConsistencySpec` was removed from this issue by owner decision.

| Finding | Action |
|:---|:---|
| High 1 (`ConsistencySpec` shape does not meet requirement) | Removed from this issue by owner decision (2026-11-26) and moved to [#235](https://github.com/fraktor-io/fraktor-rs/issues/235) as unported (not excluded). Removed from this design (§1). |
| Low 1 (`Unlimited` with stopped `Info` subscriber still loops) | Scoped D7 to dead-letter events only and added an out-of-scope row in §6. |
| Low 2 (`ActorSelection` holding weak reference) | Changed to capture `Arc<dyn ShardBoundary>` and carrier ref on construction. |
| Low 3 (`HashSet` incompatible with `no_std`) | Changed registry to `BTreeSet<TypeId>`. |
| Low 4 (Values captured by listener) | Added event sink to captured values and documented `monotonic_time` boundary fallback for clock. |
| Low 5 (Quint encoding) | Passed limit and duration via state variables and `initWith`; updated negative-control invocation to `quint test --main=...`. |
| Low 6 (Extra Consistency runs and allocations) | No longer applicable after `ConsistencySpec` moved out. |
| Low 7 (Stopped function ref) | Scoped D1 to cell actors only. |

## 11. Responses to implementation review (PR #230 bot reviews)

Eleven findings from Cursor and Devin after implementation were verified against primary sources before acting. Every fix includes a regression test confirmed to fail before the fix.

| Finding | Verdict | Action |
|:---|:---|:---|
| Cursor: listener state is `!Send` (old design draft) | Fixed | Already resolved in design review H3; implementation uses `Arc<spin::Mutex<DeadLetterListener>>`. |
| Cursor: duration 0 contradicts L5 | Fixed | Already resolved in design review; resume occurs strictly after deadline (`>`), so same-timestamp arrival under duration 0 does not resume. Pinned by Quint `limit2shortTest`. |
| Devin BUG: undeliverable `SuppressedDeadLetter` loops forever | Fixed | In `route_undeliverable`, wrap `SuppressedDeadLetter` in `DeadLetter` once; if that delivery fails, D7 drops it and breaks the loop. Added regression test where delivery to a stopped subscriber fails (before fix, `run_until_idle` hung). |
| Devin BUG: starting listener panics when unsubscriber is active | Fixed | Moved subscription from `Executor` to `ActorSystem::start_dead_letter_listener` after releasing the executor borrow. Added regression test starting unsubscriber first (before fix, panicked). |
| Devin ANALYSIS: limit `Off` still subscribes (violates L7) | Fixed | For `Off`, skip subscription and return only the handle (done alongside the move above). |
| Devin BUG: selection-resolved message overtaken by subsequent direct send | Fixed | Deliver cell targets inline within that delivery step; function refs keep synchronous execution. Added regression test sending `PoisonPill` immediately after a selection (before fix, selection message became a dead letter). |
| Devin BUG: `deadLetters` handle strongly captures itself and leaks | Fixed | Changed handler slot to hold a weak boundary ref, ID, and path, reconstructing the handle on demand. Added regression test verifying the boundary drops when the executor drops (before fix, leaked). Note: post-termination sends are dropped by closing `function_refs` on shutdown rather than by the weak ref (re-re-review Low 5). Added regression test verifying `tell` after `terminate` publishes nothing. |
| Devin BUG: listener never resumes on a custom clockless boundary | Declined | Default `ChannelBoundary` implements `monotonic_time` and `ActorSystem::set_clock` overrides explicitly. A boundary returning no time reflects a deliberate clockless design, keeping the `Duration::ZERO` fallback settled in re-review Low 4. Failing on startup is outside this issue's scope. |
| Devin BUG: with no duration, listener does not stop so watchers miss `Terminated` | Fixed | Pekko calls `context.stop(self)` at the limit. Executor reads the state machine's stop flag at the delivery boundary and executes the pending stop, also running boundary finalization after dead-letter routing. Added regression test verifying watchers receive `Terminated`. |
| Devin ANALYSIS: PBT lacks selection targets, mismatching goal doc table | Fixed | Added three operations to PBT: selection to stopped actor, selection to live actor, and suppressed message to live actor (listed in design §5). |
| Devin ANALYSIS: main Quint spec lacks ghost variable for resumed skipped count | Fixed | Added `lastNotLogged` ghost variable and `resumeNotLoggedIsExact` invariant to main spec, pinning value 1 in both resuming runs to pair with `bugOffByOneNotLogged`. |

### Responses to CodeRabbit findings (7 items)

| Finding | Verdict | Action |
|:---|:---|:---|
| Counter wrapping `u32` during suspension underflows resumed skipped count | Fixed | Switched increments to `saturating_add`. Saturated count stays at or above the limit, so `count - limit - 1` cannot underflow. Quint (unbounded integers) pins the exact formula. |
| Listener never resumes on a custom clockless boundary | Declined | Same rationale as Devin finding: default boundary provides `monotonic_time`, `set_clock` overrides explicitly, keeping re-review Low 4 fallback. |
| Listener keeps publishing to the event sink captured at startup | Fixed | Changed executor event sink to a shared cell (`Arc<spin::Mutex<Option<...>>>`) so all publishers including the listener read the current sink. Added regression test installing sink after startup (before fix, events were missed). |
| Boundary finalization skipped after selection delivery | Fixed | Called `finish_boundary` on the selection branch of `deliver` as well. Added regression test where an unresolved selection triggers dead-letter limit stop (before fix, `Terminated` was missed). |
| `Unlimited` with stopped `Info` subscriber still loops | Declined | Already documented out of scope in §6 and confirmed by owner. Occurs only when the subscriber stops while subscribed and unsubscriber is not running. |
| Origin-classification inheritance breaks when intermediate reason changes | Fixed | Preserved self-authored classification for rows previously set to `Apache-2.0` by bulk decision even when reasons change. Added unit test. |
| Classification history coupled to `--out-tsv` | Fixed | Read history from the canonical manifest `docs/design/issue-206-file-origin.tsv` so changing output path does not alter existing row handling. |
| Sink cell lock held across `publish` (added in re-review of fix commit) | Fixed | Temporary value in `if let` scrutinee lived to end of block, holding the `spin::Mutex` guard during `publish`. Because `spin::Mutex` is non-reentrant, a sink re-entering the listener on the same thread deadlocked. Fixed all three sites (listener handler, failure publish, unhandled publish) to clone in a `let` binding and drop the guard before calling `publish`. |

### Responses to re-re-review (kernel changes made during implementation)

Addressed findings from re-review of kernel changes made during implementation (pinned `790a1e0`). The sink cell (no drops or duplicates), post-selection ordering, and post-shutdown send safety were cleared.

| Finding | Verdict | Action |
|:---|:---|:---|
| Medium 1: listener stop flag only checked at `finish_boundary` entry | Fixed | When the handler transitions to stopped, it posts an internal `StopDeadLetterListener` envelope to the shard boundary and the executor stops it on delivery. Removed the per-delivery entry check and lock. Added regression tests for direct `tell` to `deadLetters` and stash draining on stop (both missed `Terminated` before fix). |
| Medium 2: extra locks and allocations per dead-letter publish | Fixed | Changed `slot` and `bus` to `spin::Once` (written once at system creation) and stored `Arc<ActorPath>` in `slot` to eliminate per-event deep clones and `Arc::new`. Kept the suppression registry behind a lock because `register_dead_letter_suppression` allows runtime registration. Remaining per-event cost is `Weak::upgrade` on the boundary (to break cycles), the registry lock, and the existing bus lock. Updated measurements reported in the PR body. |
| Low 1: concurrent multi-threaded publishing can reorder `Info` lines | Defer to #234 | Counting runs inside the lock and publishing runs outside. Deciding whether to publish under lock or document no ordering guarantee belongs to Phase 1 of the multi-threaded executor (#234). |
| Low 2: newly added locks missing from #236 inventory | Handoff in PR body | Left #236 files untouched in this PR and noted the locks in the PR body handoff section. |
| Low 3: clockless-boundary non-resumption not visible to users | Documented | Added a row to §6 and documented it in `DeadLetterSettings` rustdoc. |
| Low 4: `Unlimited` loop prevents `run_until_idle` from returning | Documented | Documented in `DeadLetterLogLimit::Unlimited` rustdoc that a loop occurs unless unsubscriber is started. Whether to start unsubscriber by default remains outside this issue. |
| Low 5: explanation of post-shutdown send safety mismatched implementation | Fixed | Updated the Devin row above to note that `function_refs` closing drops post-shutdown sends, and added a regression test confirming `tell` after `terminate` publishes nothing. |
