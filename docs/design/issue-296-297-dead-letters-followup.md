# Design: remaining dead letters fixes for #296 and #297 (nested resends, fallback path, system messages to closed mailboxes)

English | [日本語](./issue-296-297-dead-letters-followup.ja.md)

This is the design for [Issue #296](https://github.com/fraktor-io/fraktor-rs/issues/296) and [Issue #297](https://github.com/fraktor-io/fraktor-rs/issues/297). The parent is [Issue #286](https://github.com/fraktor-io/fraktor-rs/issues/286), and the implementation up to pull request [#295](https://github.com/fraktor-io/fraktor-rs/pull/295) (merged, based on `526e4f2`) is already in place. The upstream reference is Pekko v2.0.0 (read at `v2.0.0` in `$PEKKO_REPO`).

Status is design proposal. This document does not include implementation. The test owner (Opus) writes failing (red) tests first according to the "Surface required for tests" section of this document, and the implementation makes them pass afterward. Semantic choices are summarized in §6, and the owner decided all of them on 2026-11-27. §6 has been rewritten as "Owner decisions (2026-11-27)", and the implementation follows those decisions.

Revision (2026-11-27) reflects findings from the independent review (`pr298-design-review.md`, 4 high, 5 medium, 4 low), the re-review (`pr298-design-rereview.md`, 6 major, medium/low, and line numbers), and the owner's revised decision on the same day (in particular, reinterpreting `Resume` remaining in a closed mailbox so that it is published as a `DeadLetter`). Line numbers and shapes are rebased onto the state after merging `origin/main` (`020786b`). §10 records what changed and why rejected findings were not adopted.

This document adds one file:

| File | Contents |
|:---|:---|
| `docs/design/issue-296-297-dead-letters-followup.md` | This document |

## 1. Purpose and scope

Three follow-up fixes remained after the owner's inspection following pull request #295:

1. #296 Medium 1: when a dead letters subscriber resends to a stopped recipient, delivery on the sender's thread nests recursively, and unbounded resending overflows the stack (in the owner's investigation, depth 51 with 1000 resends overflowed the stack). Decide on a design that prevents nesting while keeping the current synchronous observation that subscribers have received the message by the time `tell` returns. Also fix the inaccurate rustdoc on `tell` in `crates/actor/bundle/src/kernel/actor_ref/actor_ref_value.rs` (lines 84 to 92 at HEAD) alongside the implementation.
2. #296 Medium 2 and Low: the fallback path for mailboxes without a dead letters route, redundant extraction, duplicated state, unnecessary clones, historical comments, weak assertions, and a test for the bounded-full path (extraction, duplicated state, clones, and historical comments are already resolved by #305 on `origin/main`; see §4.2).
3. #297: fix the places that silently drop system messages sent to a closed mailbox so they route to dead letters as in upstream Pekko. §5 documents the behavior verified in upstream.

§5.5 documents what is out of scope (discarding messages during full system shutdown).

## 2. Current state (verified at `526e4f2`, line numbers and shapes updated after merging `origin/main` `020786b`)

### 2.1 Path where dead letters flow on the sender's thread

- `ActorRef::send_message` (`kernel/actor_ref/actor_ref_value.rs`) calls `Mailbox::route_refused` when the mailbox refuses an envelope. On a mailbox that has a route installed, the route (a closure created by `Executor::dead_letter_route`) calls `DeadLettersShared::route_undeliverable` immediately.
- `DeadLettersShared::publish` (`kernel/actor/dead_letters_shared.rs`) calls `EventStreamBusWeak::publish`. The bus collects subscribers and calls `recipient.tell(message, recipient)` for each subscriber (`publish_through` in `kernel/event/event_stream_bus.rs`). If a subscriber is a function reference, the destination is `FunctionBoundary::post`, and the handler runs to completion inline.
- Consequently, if the subscriber's handler resends to a stopped actor, the path above recurses directly. Each cycle (`tell` -> refusal -> route -> publish -> subscriber handler -> `tell` -> ...) pushes another stack frame. No mechanism currently breaks this recursion. The rule in `route_undeliverable` that drops a `DeadLetter` payload regardless of recipient (`kernel/actor/dead_letters_shared.rs`, lines 111 to 113) only breaks loops sent to dead letters itself. It does not break a loop where a subscriber resends to another stopped actor.

### 2.2 Fallback path

- `Mailbox::route_refused` (`kernel/dispatch/mailbox.rs`) returns the envelope to the caller when no route is installed. `ActorRef::send_message` hands the returned envelope to the executor via `mailbox.hand_over(ManualTask::Envelope(refused))`, and `Executor::deliver` routes it to dead letters.
- On the production path, a route is always installed. Actor creation (`spawn_at` in `kernel/executor/executor_value.rs`) calls `mailbox.set_refused_route(self.dead_letter_route())` (the call to `set_refused_route` is at line 1292). Only unit tests create mailboxes without a route. `mailbox_test.rs` uses test helpers `Mailbox::new` and `Mailbox::sharing` instead of `Mailbox::for_actor`. Both call `with_queue` with `Weak::new()` and leave `refused_route: None` (`kernel/dispatch/mailbox.rs`, lines 98 to 114; `mailbox_test.rs`, lines 361 to 379). The only callers of `Mailbox::for_actor` are `spawn_at` (line 1291) and `mailbox_run_test.rs` line 418, and the only caller of `ActorRef::for_mailbox` is `spawn_at` (line 1295). Not a single test currently exercises the fallback path (the branch where `route_refused` returns `None` and falls through to `hand_over`). Making the route mandatory requires updating not only `Mailbox::for_actor`, but also `with_queue`, `Mailbox::new`, `Mailbox::sharing`, and the unit tests that call them (`mailbox_test.rs` and `mailbox_run_test.rs` line 418) (§4.1).
- `Executor::deliver` has one more branch that bypasses the route. When `enqueue` on a live entry's mailbox refuses an envelope arriving from the boundary (the `Err(refused)` branch at `executor_value.rs`, lines 2839 to 2843), it calls `dead_letters_shared.route_undeliverable` directly instead of going through `route_refused`. This branch is reachable in production (when the entry still exists but its mailbox is closed, or when a bounded mailbox is full).

### 2.3 Places that silently drop system messages

`SystemMessage` is an enum in `kernel/dispatch/system_message.rs` (`pub(crate)`). At the baseline after merging `origin/main`, it has only four variants: `Create`, `Resume`, `Terminate`, and `ChildTerminated`. Other upstream variants will be added in the stages that send them (Stage 4c onward, #255 and others). The table in §5.3 maps all upstream variants and notes which ones are not yet in the ported enum. Six places touch closed mailboxes:

1. `Executor::send_system` (`executor_value.rs`, lines 572 to 576) discards the result of `Mailbox::system_send` with `.ok()`. This function only sends `Create` (`restart_child` line 2988, `apply_all_for_one` line 3096, `finish_recreate` line 3327) and `Resume` (`fail_supervisor` line 3170, `finish_recreate` line 3336). `Terminate` and `ChildTerminated` do not go through here (see items 2 and 3).
2. `Executor::stop` (line 1698) calls `Mailbox::system_send(&mailbox, SystemMessage::Terminate).ok()` directly. A second stop to a closed mailbox silently disappears here.
3. `Executor::finish_terminate` (line 1748) calls `Mailbox::system_send(&entry.mailbox, SystemMessage::ChildTerminated { .. }).ok()` directly. When the parent has already closed (stop overtaking), the message silently disappears here.
4. `Executor::spawn_at` (line 1313) calls `Mailbox::system_send(&mailbox, SystemMessage::Create).ok()` directly. Because the mailbox is freshly created and open, this is not a closed-mailbox path. It is listed for completeness, and §5.4 only changes items 2 and 3.
5. `Executor::queued_to_dead_letters` (`executor_value.rs`, lines 1979 to 2000; `drop(system)` is at line 1990) drops the system messages returned by `Mailbox::close` during actor termination, with a comment stating that system messages are meaningless for a closed mailbox (lines 1984 to 1987). Upstream `Mailbox.cleanUp` calls `systemEnqueue` on the dead letter mailbox for each remaining system message (§5.1).
6. `Executor::stop_all` (`executor_value.rs`, around line 2622) collects `held.push(entry.mailbox.close())` and drops them all with `drop(held)`. This is full system shutdown and is handled separately in §5.5.

Therefore, the statement that all system messages to a closed mailbox disappear in a single place does not match the current code. Entry points are split across `send_system`, `stop`, and `finish_terminate`, and different variants take different paths. §5.4 consolidates all three into the same rerouting path.

Both the doc comment on the `SystemMessage` enum (`kernel/dispatch/system_message.rs`, lines 27 to 28) and the doc comment on `send_system` (`executor_value.rs`, lines 570 to 571) still state that messages to a closed mailbox are dropped. §5.4 updates both docs to state that messages to a closed mailbox follow upstream dead letter rules (suppressed variants become `SuppressedDeadLetter`, and others become `DeadLetter`). The `system_enqueue` doc statement that rerouting is the caller's responsibility stays unchanged.

`Mailbox::system_enqueue` itself simply returns `Err(message)` when closed, leaving rerouting to dead letters as the caller's responsibility. Upstream is the opposite: `Mailbox.systemEnqueue` checks for the closed marker (`NoMessage` at head) and reroutes to the dead letter mailbox itself (§5.1). Because rerouting responsibility was not centralized in one place, callers diverged between dropping and routing.

## 3. #296 Medium 1: preventing nesting

### 3.1 Candidates

There are three candidates. All three keep the starting premise that sends to a stopped recipient flow to dead letters and subscriber handlers run on the sender's thread.

#### Candidate 1 (recommended): publication trampoline

`DeadLettersShared::publish` hands each publication job to a trampoline port. The port owns the active flag and the queue (placed as described below).

- When a non-reentrant (outermost) call arrives, it sets the flag, publishes, and enters a loop that drains the queue in order. The loop runs until the queue is empty, keeping stack depth constant.
- A reentrant (nested) call appends the publication job to the tail of the queue and returns immediately. The outermost loop drains it in FIFO order.
- Each queued unit is a closure capturing the bus and the event. Subscriber collection (`recipients_of`) happens when the job runs rather than when it is queued (see the "Changed observations" row in §3.3).
- Place the hook in a single location: `DeadLettersShared::publish`. Every dead letter publication passes through it. Whether entry comes from the refused-envelope route, executor `deliver`, mailbox cleanup (`publish_dead_letter`), or a direct send to the dead letters handle (`route_at_dead_letters`), nesting flattens into the same queue.
- **The kernel port owns the abstraction, and the adaptor provides the implementation.** Do not place `#[cfg(feature = "std")]` or `std::thread_local!` in the kernel. `syn-check`'s `cfg-std-forbid` rule forbids `#[cfg(feature = "std")]` and `use std::` in the kernel, and it is a required CI gate. Do not add suppression comments. Place the following port in `kernel/actor/dead_letter_trampoline.rs`:

  ```rust
  pub type DeadLetterJob = Box<dyn FnOnce() + Send + 'static>;

  /// Runs dead letter publications one at a time on the calling path.
  pub trait DeadLetterTrampoline: Send + Sync {
    /// Runs `job` now, or queues it behind the run already under way and
    /// returns.
    fn run(&self, job: DeadLetterJob);
  }
  ```

  Precedents are `LockFactory` / `RawLock` and `FailureCatcher` / `UnwindCatcher`.
  - **Visibility.** Make `DeadLetterTrampoline` `pub`. Like `FailureCatcher`, it is a port so that `fraktor-testkit`'s `FraktorSpec` (outside `fraktor-actor`) can pass the std `SenderThreadTrampoline` into `ActorSystem`. Keep `SharedTrampoline` as `pub(crate)` because it is the kernel default. Make `SenderThreadTrampoline` `pub` in the adaptor. On `ActorSystem`, add a constructor `pub fn with_dead_letter_trampoline(name, boundary, trampoline: Arc<dyn DeadLetterTrampoline>)` mirroring `with_failure_catcher`, and a setter `pub fn set_dead_letter_trampoline(&self, trampoline: Arc<dyn DeadLetterTrampoline>)` mirroring `set_event_sink`. The setter is needed so `FraktorSpec` can install the trampoline after constructing a system with `with_failure_catcher`. `Executor::set_dead_letter_trampoline` is `pub(crate)`. These four items (the port, the std implementation, the constructor, and the setter) are the only new public surface; §7 reflects this count.
  - **Storage.** `DeadLettersShared` holds `trampoline: spin::Mutex<Option<Arc<dyn DeadLetterTrampoline>>>`. Do not use `spin::Once` like `bus`, because `Executor::new` (called by `ActorSystem::new`) installs the kernel default `SharedTrampoline`, and `with_dead_letter_trampoline` must later replace it with `SenderThreadTrampoline`. `DeadLettersShared::new` takes no arguments and starts empty. `Executor::new` immediately calls `set_dead_letter_trampoline(Arc::new(SharedTrampoline::new()))`, and `with_dead_letter_trampoline` replaces it before spawning actors. Replacement runs inside `Executor::lend`. Jobs run outside the executor lock (publication does not borrow the executor). `publish` clones the `Arc` under the lock, releases the lock, and then calls `run`. Because jobs are `Box<dyn FnOnce() + Send>`, verify at implementation time with the compiler that cloned `EventStreamBusWeak` and event types are `Send`. Also verify at the same stage whether `SystemMessage` needs a `Send + Sync` assertion. If publication occurs before installation (during construction), run the job inline (same as current nesting).
  - **Who installs the std implementation.** Current `ActorSystem::new` and `with_setup` are kernel constructors and install the default `SharedTrampoline` via `Executor::new`. No std-specific `ActorSystem` constructor exists yet. Std assembly lives in `fraktor-testkit`'s `FraktorSpec::with_hooks_and_settings` (where `attach_wait_driver` is called), which calls `set_dead_letter_trampoline(Arc::new(SenderThreadTrampoline::new()))` on the system built with `ActorSystem::with_failure_catcher`. Among ported tests that call `ActorSystem::new` directly, only the trampoline test in §7.1 explicitly uses `with_dead_letter_trampoline`. For the multithreaded stage (#234), add a completion criterion that the std `ActorSystem` constructor with a std dispatcher installs `SenderThreadTrampoline` by default. Until then, §3.3 and §3.4 explicitly note that `ActorSystem::new` defaults to `SharedTrampoline`.
- **Std implementation (adaptor).** `SenderThreadTrampoline` in `adaptor/sender_thread_trampoline.rs` stores an active flag (`Cell<bool>`) and a queue (`RefCell<VecDeque<DeadLetterJob>>`) in `std::thread_local!`. The outermost call sets the flag, runs the job, and then drains the queue in FIFO order until empty. Nested calls push to the queue and return. Do not hold a borrow of the queue while running a job.
- **Kernel default (single-threaded / `no_std` environments).** `SharedTrampoline` stores one flag and one `VecDeque` behind a `spin::Mutex`. The outermost call sets the flag under the lock, pops one job, drops the lock, runs the job, and repeats. Nested calls push and return. Because the lock is held only while pushing and popping, a nested publication inside a job never deadlocks waiting for the same lock. This default targets single-executor environments. Using it in a multithreaded environment allows one thread draining the queue to run a job pushed by another thread, which breaks #286's rule that subscriber handlers run on the sender's thread. **`SharedTrampoline` is per-`Executor` (per-system).** Therefore, the statement that the queue is thread-wide and system-agnostic does not hold for the kernel default (§3.3 splits the table by implementation).
- Even under `no_std`, the #296 stack overflow does not remain. The default also queues jobs and drains iteratively, so recursion depth does not grow with resend count. Do not fall back to direct publication under `cfg(feature = "std")`. In interrupt-driven environments, assume interrupt handlers do not acquire `SharedTrampoline`'s `spin::Mutex` (do not publish directly). If interrupts must publish, they hand the publication off to the main loop rather than calling `run` while holding a lock.
- The queue is system-agnostic only when all systems use the std `SenderThreadTrampoline`. If a subscriber in system A sends to a stopped actor in system B on the same thread, system A's outermost loop drains system B's publication. The sender thread is the same, and order is FIFO across the whole thread. Splitting queues per system is rejected because each nested entry would need flag matching and would add failure modes. With the kernel default `SharedTrampoline`, when system A's handler drives system B, system B becomes the outermost call of its own `SharedTrampoline` and runs inline (reverting to nesting). §3.3 documents the tradeoff for each implementation.
- Panic safety: if a subscriber handler unwinds on panic, leaving the flag set would trap all future publications on that thread in the queue forever. The loop uses an RAII guard over the flag and queue that clears the flag and discards remaining queued publications on unwind. Discarding them is consistent with the current fatal-error handling (`Lent` in `Executor::lend`), which does not guarantee continuation after a panicking delivery.
- During thread teardown, TLS destruction causes `LocalKey::with` to panic. `SenderThreadTrampoline` uses `try_with` and runs the job inline on `Err` (falling back to nesting only during TLS teardown).

#### Candidate 2: depth cap

Count publication depth and drop dead letters beyond a cap (such as 32), or stop resending at the cap.

- This is the smallest implementation, but upstream has no cap. Letters past the cap are lost, and the count subscribers observe depends on how messages were sent. Upstream provides no basis for choosing any specific number.
- Queuing once a cap is reached instead of dropping is just Candidate 1 with an arbitrary threshold added; Candidate 1 alone is enough.
- Rejected. Adopting a cap would require justifying behavior absent from upstream and justifying the specific limit (as requested in issue #296). The owner decided not to impose a depth cap (§6, Decision 2).

#### Candidate 3: narrow recursion breaking (only the refused route, or only function-ref delivery)

- Placing a flag only on the refused route (after `route_refused`) covers only one of the entry points in §2.1. Direct sends to the dead letters handle and dead letters emitted from `FunctionBoundary::post` after a function ref closes remain uncovered, leaving loop entry points open.
- Turning function-ref delivery into an asynchronous queue as in upstream matches upstream structure most closely, but breaks the synchronous observation decided in #286 (that subscribers have received the message by the time `tell` returns). This conflicts with the premise of this work and is rejected.

### 3.2 Behavior of the recommended design

With Candidate 1, the 1000-resend experiment behaves as follows. The subscriber handler reads the sequence number in the received letter and, if it is less than 1000, increments the number and resends to the stopped actor. Inside the outermost `tell`, 1001 publications run sequentially at constant stack depth, and by the time `tell` returns, the subscriber has received every letter. A handler that resends forever never terminates, which is the same in upstream: upstream keeps enqueuing letters into the subscriber actor's mailbox and keeps the dispatcher thread running. Neither overflows the stack. The difference is not whether infinite work terminates, but whether stack depth stays bounded.

Order stays FIFO. A nested letter never delivers ahead of the remaining subscribers of the outer letter. One complete publication (collecting subscribers and delivering to all of them) finishes before the next queued publication starts. This matches upstream order, where a subscriber actor finishes handling one letter before receiving the next.

### 3.3 Observation table: what is preserved and what changes

In upstream, dead letters subscribers are actors: sends to `deadLetters` enqueue into the subscriber actor's mailbox and a dispatcher thread delivers them asynchronously. In #286, the port intentionally chose synchronous delivery on the sender's thread for function-ref subscribers. Candidate 1 preserves that synchronous delivery at the outermost call and brings nested calls closer to upstream's asynchronous ordering.

| Observation | Upstream (Pekko) | Current port (up to #295) | After Candidate 1 |
|:---|:---|:---|:---|
| Subscriber has received the letter when the outermost `tell` returns | Not guaranteed (async through mailbox) | Preserved | Preserved |
| Subscriber has received nested letters (from subscriber resends) when the outermost `tell` returns | Not guaranteed | Preserved (uses stack proportional to depth) | Preserved |
| Stack depth | Bounded (mailbox processing is iterative) | Grows linearly with resend count and overflows | Bounded (constant) |
| Letter ordering | Subscriber actor's mailbox order | Recursive depth-first order (nested letter arrives before remaining subscribers of outer letter) | FIFO per publication unit (nested letter arrives after outer publication finishes) |
| When the subscriber set for a nested letter is resolved | When the dispatcher delivers | At the moment of nested publication | When the outermost loop drains that letter (may be later than publication time) |
| Thread running subscriber handlers | Subscriber actor's dispatcher thread | Sender's thread | Sender's thread (thread of the outermost call) |
| When a subscriber handler drives another system | That system's dispatcher thread runs it (handler does not wait) | Nested publication runs inline | Std `SenderThreadTrampoline`: does not run until handler returns (per-thread, system-agnostic). Kernel default `SharedTrampoline`: runs inline (per-system instance, so the driven system is its own outermost call) |
| Infinite resending | Does not terminate (mailbox keeps growing) | Crashes with stack overflow | Does not terminate (queue keeps draining). Does not crash |
| Rule that drops a letter whose payload is `DeadLetter` (top of `route_undeliverable`, ignoring recipient) | Differs by path (`onDeadLetterMailboxEnqueue` drops `DeadLetter` payload, while `DeadLetterActorRef.!` tries `specialHandle` on the inner message first) | Present (`route_undeliverable` drops regardless of recipient) | Unchanged |

Two observations change under both implementations: ordering changes from depth-first to per-publication FIFO, and the subscriber set for nested letters is resolved when drained rather than when queued. A third observation (if a subscriber handler waits on another system's publication, that publication does not run until the handler returns) applies only to systems using std `SenderThreadTrampoline`; under the kernel default `SharedTrampoline`, it runs inline. Users cannot rely on the current depth-first order. Depth-first order was an accidental byproduct of recursion, which `docs/guides/porting-rules.md` classifies as a structural mismatch. Per-publication FIFO is closer to upstream mailbox order. The third item is the cost of not splitting queues per system, and systems using the std implementation communicate it to users in rustdoc (§3.4).

Quint: the trampoline changes only the stack depth and ordering of the same publications. It does not change `sysDead` counted by `sendSys` in `actor_termination.qnt` (lines 193 to 195) or the invariants checked by `invariant` (lines 558 to 562). This design does not change the `actor_termination.qnt` or `dead_letter_listener.qnt` specifications.

### 3.4 Rustdoc updates

Update `ActorRef::tell`'s rustdoc at implementation time to state the following facts without history:

- Sends to a stopped recipient go to dead letters, and subscriber handlers run on the sender's thread.
- Subscriber handlers may send to other actors, including stopped actors. Dead letters produced by those sends are delivered without nesting.
- Do not drive the same system from inside a subscriber handler (including `run_until_idle`, waiting on an `ask` reply, or spawning and stopping actors). The executor is lent out during `run`, so those calls will wait.
- In a system using std `SenderThreadTrampoline`, do not drive another system from inside a subscriber handler (including waiting on an `ask` reply). The other system's dead letters will not drain until the handler returns (§3.3). Under the kernel default `SharedTrampoline` (current `ActorSystem::new`), they run inline and do not block.

HEAD's rustdoc on `tell` (`kernel/actor_ref/actor_ref_value.rs`, lines 84 to 92) currently states: "If the actor has stopped, the message goes to dead letters on this (the sender's) thread, before `tell` returns (issue #286)", which promises synchronization and cites issue history. Rewrite this text during implementation to remove the "before `tell` returns" guarantee and the issue reference. Keep the thread fact (runs on the sender's thread) and the warning not to drive the same system.

FIFO ordering and "subscribers receive the letter before the outermost `tell` returns" fall under `docs/guides/porting-rules.md`'s rule against documenting narrowed behavior as a public API contract. State only facts in rustdoc, and do not promise ordering or synchronization as a contract. Turning them into a contract would require a new owner decision.

## 4. #296 Medium 2 and Low

### 4.1 Medium 2: remove the fallback path and unify on the single production path

The recommended changes are:

1. Remove the fallback path. Add a mandatory refused-envelope route parameter to `Mailbox::for_actor` (keeping the existing type `Arc<dyn Fn(Envelope) + Send + Sync>`). Make it impossible to construct a mailbox without a route. Change `route_refused` so it no longer returns `Option<Envelope>` and instead invokes the route directly. Remove the `hand_over(ManualTask::Envelope(refused))` branch in `ActorRef::send_message`.
   - Kernel unit tests pass a recording route (a closure that appends received envelopes to a list) into `for_actor`. Tests then verify the same path as production (refusal -> route called inline) and no longer depend on executor `deliver`.
   - `ManualTask::Envelope` itself remains because boundary-delivered envelopes still use it. Only its use for carrying refused envelopes is removed. (It went with [#2446](https://github.com/fraktor-io/fraktor-rs/issues/2446): the boundary delivers no envelopes any more.)
   - Making the route mandatory does not force mailbox unit tests to import dead letter rules. The route is just a function, and a recording closure suffices. Dependency direction stays unchanged (only the executor and test setups construct routes).
2. Route the `enqueue` refusal branch in `Executor::deliver` through the same route. Reattach the recipient to the refused envelope, call `mailbox.route_refused(refused)`, and remove the direct `route_undeliverable` call. Refused envelopes from closed or full mailboxes then follow a single path regardless of whether entry came from `tell` or the boundary. Destination and suppression rules stay identical; only the call site changes. Subscribers are invoked on the thread running `deliver`. That thread is not necessarily the sender's thread (in the multithreaded stage, the sender may have already returned).

Keeping the fallback path instead of deleting it would serve only as insurance against forgetting to install a route, cementing the current state where that insurance only executes in unit tests. Making the route mandatory prevents omission at the type level, so no fallback is needed.

### 4.2 Low items

| Item (issue #296 Low) | Current state / fix |
|:---|:---|
| Three extraction sites ("third extraction at 2986-2997" in the issue: cloning the dead letters handle via `let dead_letters = self.dead_letters.clone();` to pass to `route_undeliverable`, around old lines 2462, 2483, and 2995) | Already resolved by #305 (`9db2732`, `origin/main`), which consolidated them into `Executor::route_undeliverable` and removed the clones. The earlier draft's mention of "three scans in `notify_watchers`" was a misread (Review Medium 1). Merging `notify_watchers` into one scan is separate cleanup outside this issue and is not required by this design |
| Duplicated state between `routes_closed` and `terminated` | Already resolved by #305, which removed `terminated` and made `routes_closed: Arc<AtomicBool>` the single source of truth |
| Unnecessary clones | Already resolved by #305, which routed through `self.route_undeliverable(message, sender, recipient)` and removed `dead_letters.clone()` |
| Historical comments | Already resolved by #305 and #279 (`661af21`). CI from #279 forbids `let _ =` and review-history phrasing |
| Weak assertion (`dead_letters_on_sender_thread_regression_test.rs`) | `9a29285` added full comparison of the notification sequence. The `assert_eq!` after the second watch still lacks a failure message. The remaining work is adding that message and one more `run_until_idle` call to confirm a third entry is not emitted. Keep as a small addition |
| Bounded-full path test | Covered separately in §7.3. If it overlaps with Stage 5 (#256), place it on #256's side |

## 5. #297: system messages to closed mailboxes

### 5.1 Behavior verified in upstream

The upstream references are Pekko v2.0.0 `actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala`, `Mailbox.scala`, `actor/ActorRef.scala`, and `dispatch/sysmsg/SystemMessage.scala`.

1. Definition of the dead letter mailbox (`Mailboxes.scala`, lines 54 to 66). `deadLetterMailbox` is closed immediately after construction via `becomeClosed()`, and its queue forwards regular envelopes to `onDeadLetterMailboxEnqueue` (lines 69 to 73). The override for system messages is two lines (`systemEnqueue`, lines 62 to 63):

   ```scala
   def systemEnqueue(receiver: ActorRef, handle: SystemMessage): Unit =
     deadLetters ! DeadLetter(handle, receiver, receiver)
   ```

   A system message sent to a closed mailbox is wrapped in `DeadLetter` and sent to the dead letters handle (`DeadLetterActorRef`). The payload is the system message itself, and both sender and recipient are `receiver`, the owner of the closed mailbox. Because system messages have no separate sender, this is the only possible form.
2. Arrival at a closed mailbox (`Mailbox.scala` `systemEnqueue`, lines 500 to 512; closed-marker check at line 504, forwarding at line 505). A normal mailbox's `systemEnqueue` checks whether the queue head is `NoMessage` (the closed marker) and calls `deadLetterMailbox.systemEnqueue(receiver, message)` itself. Callers do not choose between dropping and forwarding. Cleanup does the same: `Mailbox.cleanUp` (lines 354 to 369) and the remainder in `processAllSystemMessages` (lines 303 to 347) call `dlm.systemEnqueue(actor.self, msg)` for each remaining system message.
3. When the dead letters handle receives a `DeadLetter` (`DeadLetterActorRef.!` and `EmptyLocalActorRef.specialHandle` in `ActorRef.scala`). The handle checks special cases on the inner message first; if none match, it publishes the `DeadLetter` as-is to the event stream. The special cases are:
   - Payload is `Watch`: sends `DeathWatchNotification(watchee, existenceConfirmed = false, addressTerminated = false)` as a system message back to the watcher and does not publish. Does not reply if either the watcher or watchee is dead letters itself.
   - Payload is `Unwatch`: does not publish as a `DeadLetter` and silently drops it (`specialHandle` in `ActorRef.scala`, line 671; `DeadLetterActorRef.!` checks `specialHandle` first at line 711). Sends no reply.
   - Payload implements `DeadLetterSuppression`: publishes `SuppressedDeadLetter(message, sender, deadLetters)` instead of `DeadLetter`. The sender is the wrapper's sender (the closed mailbox owner), and the recipient (the handling ref) is the dead letters handle.
   - Everything else: publishes the `DeadLetter` wrapper as-is. Both sender and recipient are the closed mailbox owner.

#### Termination cleanup order (verified in upstream)

| Order | What flows to dead letters | Upstream | Port (this design) |
|:---:|:---|:---|:---|
| 1 | Overflow from `postStop`'s `unstashAll` (bounded only) | `UnrestrictedStash.postStop` (lines 99 to 101) -> `unstashAll` (lines 226, 244 to 251) -> `enqueueFirst` (lines 270 to 276). Bounded overflow is refused inside `postStop` and goes to dead letters before `cleanUp` (unbounded `enqueueFirst` is line 620; bounded overflow is lines 642 to 650) | At termination entry, read `entry.mailbox.number_of_messages()` (`mailbox.rs`, lines 343 to 345) before `close()` to record the backlog. Take `entry.stash` and pass the recorded backlog to `discard_stash_overflow` (`executor_value.rs`, lines 1934 to 1947) to route victims (currently lines 1935 to 1939 read `number_of_messages()` themselves). Victims route before system messages as in upstream, and the remaining stash is held until after `close()` |
| 2 | System messages remaining in the mailbox system queue | `Mailbox.cleanUp` (lines 354 to 369): `systemDrain` (lines 356 to 365) -> `dlm.systemEnqueue` (line 363). Messages that arrived during the `Terminate` turn also appear here | `queued_to_dead_letters` passes `system` returned by `close()` in order to `route_closed_system_message`. `Terminate` is suppressed; `Resume` and `Create` become `DeadLetter` (§5.4) |
| 3 | Stash (messages returned to queue head by `postStop`, and messages retained from step 1) | `messageQueue.cleanUp` (lines 367 to 368). Because `unstashAll` repeatedly calls `enqueueFirst` from the back, stashed messages sit at the head of the queue ahead of regular envelopes | Route the stash retained from step 1 after system messages and before regular envelopes. Stage 3 queues are `UnboundedQueue` (`spawn_at`, line 1289), but mailbox capacity from `DispatchSettings` is stored in `entry.capacities` and used by `discard_stash_overflow` (lines 1283, 1935 to 1939). Even in Stage 3, victims are non-zero when a bounded capacity is configured |
| 4 | Regular envelopes in the queue | Same `messageQueue.cleanUp` | `envelopes` returned by `close()` |
| 5 | Remaining system messages drained in the same `systemDrain` batch as `Terminate` (Stage 4) | `processAllSystemMessages` (lines 303 to 347). After closing during `Terminate` handling, remaining `messageList` entries are passed to `dlm.systemEnqueue` at lines 322 to 341, after stash and regular envelopes | The port pops one system message at a time (`mailbox.rs`, lines 405 to 413), so there is no "same-batch remainder"; remaining messages stay in the queue when closed and drain earlier in step 2. In Stage 3, the remaining variants are `Terminate`, `Resume`, and `Create` (the same set as line 1976 of the `#234` design). `Terminate` is suppressed; `Resume` and `Create` emit one `DeadLetter` log line each. Because upstream drains same-batch remainders after queue cleanup, only that relative order differs. If Stage 4 observes a difference, change `process_all_system_messages` to batch like upstream and route post-close remainders after queue cleanup (add to Stage 4c #255 completion criteria) |
| 6 | `stop_all` (full system shutdown) | None | Drop (Decision 3, §5.5) |

The steps (consolidated in `queued_to_dead_letters`) are:

1. Read `entry.mailbox.number_of_messages()` before `close()` (the backlog).
2. Take `entry.stash` and pass the backlog to `discard_stash_overflow` to route victims (table step 1).
3. Call `entry.mailbox.close()` (`mailbox.rs`, lines 310 to 330; drain is at lines 318 to 321).
4. Pass each system message in order to `route_closed_system_message` (step 2).
5. Route the remaining stash (step 3).
6. Route the envelopes returned by `close()` (step 4).

If `close()` were called first, `queue.drain()` (line 320) would reset `number_of_messages()` to 0 and change `discard_stash_overflow`'s available room to `capacity - 0`. The existing bounded test `bounded_stash_stop_counts_the_queued_backlog_against_the_mailbox_capacity` (`actor_with_bounded_stash_spec.rs`, lines 277 to 296) expects `room = 3 - 2 = 1` with `late1` and `late2` still in the queue at stop time, producing `hello2, hello1, hello3, late1, late2`. Reading backlog before `close()` preserves `room = 3 - 2 = 1`, giving victims `hello2, hello1`, remaining stash `hello3`, and envelopes `late1, late2` as expected. Reading it after `close()` would yield `room = 3 - 0 = 3` and `hello1, hello2, hello3, late1, late2`, failing the test.

On the `postStop` `unstashAll` path, when the stop hook calls `ActorContext::unstash_all`, `discard_stash_overflow` (line 2021) inside `Executor::unstash_all` (lines 2010 to 2023) routes victims immediately and pushes the remainder to the head of the queue via `send_first`. In that case `entry.stash` is empty, so steps 2 and 5 are no-ops; the stashed messages are included in `close()`'s envelopes and route after system messages (matching upstream). `stash_to_dead_letters` (lines 1957 to 1968) is the alternate path when the stop hook did not call `unstash_all`, corresponding to steps 2 and 5. Both paths use `discard_stash_overflow`.

Verified facts: `UnrestrictedStash.postStop`'s `unstashAll` returns stashed messages to the head of the queue, and `Mailbox.cleanUp` drains system messages first and then runs `messageQueue.cleanUp` for stashed messages and regular envelopes. Thus the order "overflow -> system messages -> stash -> regular queue envelopes" is sound. That `postStop` runs before `detach` was verified in `FaultHandling.finishTerminate` (lines 247 to 276; `aroundPostStop` at line 254, `dispatcher.detach` at line 261). `detach`'s `unregister` calls `mailbox.cleanUp()` (`AbstractDispatcher.scala`, lines 279 to 285; line 284).

Quint: cleanup order, suppression, and log wording are not modeled in `actor_termination.qnt`. `finishTerminate` (lines 227 to 241) only adds remaining `sys` to `sysDead` on close (line 236), so the model cannot check the ordering in this section. Do not change `actor_termination.qnt`.

### 5.2 Which variants are suppressed

Only two system message types implement `DeadLetterSuppression` in upstream:

- `Terminate` (`with DeadLetterSuppression` in `SystemMessage.scala`)
- `DeathWatchNotification` (also `with DeadLetterSuppression`)

Regular messages such as `Terminated` and `PoisonPill` are also suppressed, but they are not system messages. `Create`, `Recreate`, `Suspend`, `Resume`, `Supervise`, `Watch`, `Unwatch`, and `Failed` are not suppressed. Because `Resume` does not implement `DeadLetterSuppression` in upstream, a closed mailbox does not suppress it: it publishes `DeadLetter(Resume)` and the listener logs one line (§5.3, §5.4). `Watch` and `Unwatch` are not suppressed either; they are never published due to the special handling in §5.1 item 3.

The port-specific `ChildTerminated` has no direct upstream system message counterpart. On 2026-11-27, the owner decided to suppress it (§6, Decision 5) to match upstream `DeathWatchNotification`, which carries child termination and is suppressed. Thus the suppressed system message variants in the port are `Terminate`, `DeathWatchNotification`, and `ChildTerminated`. At the baseline after merging `origin/main`, the enum has only four variants (`Create`, `Resume`, `Terminate`, `ChildTerminated`); `DeathWatchNotification` will be added in Stage 4c (#255), and Decision 5 still applies then.

Suppressed letters are not counted in dead letter logs, but `AllDeadLetters` subscribers receive them as `SuppressedDeadLetter`. The port's `DeadLetterListener` and `DeadLettersShared::is_suppressed` already match this upstream distinction. However, because the port's suppression check uses the `TypeId` of `Message`'s payload, it cannot distinguish individual variants of the `SystemMessage` enum. The surface in §5.4 therefore matches on enum variants.

Quint: `receiveSuppressed` in `dead_letter_listener.qnt` (lines 129 to 139) treats suppression as type-agnostic (it receives `SuppressedKind` and neither counts nor logs it). Which variants are suppressed, including suppressing `ChildTerminated`, cannot be checked by this spec. Do not change `dead_letter_listener.qnt`.

### 5.3 Mapping table: upstream variants and ported variants

| Upstream system message | Suppressed | Form after dead letter mailbox | Ported `SystemMessage` | Port handling (this design) | Listener log label |
|:---|:---:|:---|:---|:---|:---|
| `Create` | No | Publishes `DeadLetter(Create, receiver, receiver)` | `Create` (exists) | Same | `[fraktor_actor::kernel::dispatch::system_message::Create]` |
| `Recreate` | No | Publishes `DeadLetter(Recreate, receiver, receiver)` | `Recreate { cause }` (not yet present; add when sent) | Same | `[fraktor_actor::kernel::dispatch::system_message::Recreate]` |
| `Suspend` | No | Publishes `DeadLetter(Suspend, receiver, receiver)` | `Suspend` (not yet present) | Same | `[fraktor_actor::kernel::dispatch::system_message::Suspend]` |
| `Resume` | No | Publishes `DeadLetter(Resume, receiver, receiver)` and listener logs one line (`Resume` is not `DeadLetterSuppression`) | `Resume` (exists) | Upstream `Resume` is the resume message sent to children (`resumeChildren`, `Children.scala` lines 216 to 219 -> `InternalActorRef.resume`, `Dispatch.scala` lines 156 to 158). Ported `SystemMessage::Resume` corresponds to that. On a closed mailbox, publish as `DeadLetter(Resume)` without suppression so the listener logs one `Message [...Resume]` line. Self-resumption is a direct `resume_mailbox` call (`executor_value.rs`, lines 580 to 585; `system_invoke` at lines 1549 to 1551), not a message (§5.4) | `[fraktor_actor::kernel::dispatch::system_message::Resume]` |
| `Terminate` | Yes | Publishes `SuppressedDeadLetter(Terminate, receiver, deadLetters)` | `Terminate` (exists) | Same | Not logged (`SuppressedDeadLetter` is not counted) |
| `Supervise` | No | Publishes `DeadLetter(Supervise, receiver, receiver)` | `Supervise { child, is_async }` (not yet present) | Same | `[fraktor_actor::kernel::dispatch::system_message::Supervise]` |
| `Watch` | No (special) | Not published. Replies to watcher with `DeathWatchNotification(watchee, false, false)` | `Watch { watchee, watcher }` (not yet present; Stage 4c) | §5.4 item 2. Once `Watch` arrives in Stage 4c, initially reply with regular `Terminated` (§6, Decision 4) | Not logged |
| `Unwatch` | No (special) | Not published. Silently dropped (`specialHandle`, line 671) | `Unwatch { watchee, watcher }` (not yet present; Stage 4c) | Not published. Emits neither `DeadLetter` nor `SuppressedDeadLetter`, silently dropped | Not logged |
| `Failed` | No | Publishes `DeadLetter(Failed, receiver, receiver)` | `Failed { child, cause }` (not yet present) | Same | `[fraktor_actor::kernel::dispatch::system_message::Failed]` |
| `DeathWatchNotification` | Yes | Publishes `SuppressedDeadLetter(DeathWatchNotification, receiver, deadLetters)` | `DeathWatchNotification { actor, existence_confirmed, address_terminated }` (not yet present; Stage 4c) | Match upstream in Stage 4c. Currently, a custom `watch_with` notification to a closed watcher is published as `DeadLetter(custom, watcher, watcher)` in the closed branch of `enqueue_termination`, logging one line (upstream logs none). In #297, fix closed-watcher notification to pass `Message::new(notice)` (`Terminated`) to `route_undeliverable` regardless of custom message. Because `Terminated` is suppressed, it becomes `SuppressedDeadLetter` and logs nothing. Discard the custom payload (upstream never constructs it because DWN is not delivered). Once Stage 4c sends DWN, route `DWN` as suppressed per upstream | Not logged |
| (Not in upstream) | None | None | `ChildTerminated { child }` (exists) | Suppressed (owner decision, 2026-11-27; §6, Decision 5). Publishes `SuppressedDeadLetter(ChildTerminated, receiver, deadLetters)` | Not logged |

The "Listener log label" column shows the `<name>` portion of `DeadLetterListener`'s `Message [<name>] ...` output (only for system messages published as `DeadLetter`). Upstream prints the per-variant class name via `unwrapped.getClass.getName` (`DeadLetterListener.scala`, lines 139 to 140). Because the port currently prints `Message::payload_type_name()` (`core::any::type_name::<T>()`), wrapping the enum directly would print `SystemMessage` for every variant (Review High 3). Give `SystemMessage` a per-variant `class_name` method and have the listener read it (§5.4). The port's namespace differs from upstream (`fraktor_actor::kernel::dispatch::system_message::Create` instead of `org.apache.pekko.dispatch.sysmsg.Create`), so the literal log string does not match upstream. Preserving the variant identity is the goal; matching the upstream string verbatim is not a requirement of this design. When adding variants in later stages, verify that `class_name` stays aligned with the actual `type_name`.

Upstream's `NoMessage` is the closed marker itself and is never sent as a system message. The ported enum has no equivalent, so no handling is needed.

### 5.4 Target structure and signatures

Centralize rerouting responsibility in one place. This section adds two `pub(crate)` methods. The only new public APIs are the four items in §3.1 (`DeadLetterTrampoline`, `SenderThreadTrampoline`, `ActorSystem::with_dead_letter_trampoline`, and `ActorSystem::set_dead_letter_trampoline`); §7 reflects this count.

1. Add a system-message routing method on `DeadLettersShared`:

   ```rust
   pub(crate) fn route_system_undeliverable(
     &self,
     message: SystemMessage,
     recipient: ActorRef,
     dead_letters: &ActorRef,
   )
   ```

   - Route `Terminate` and `ChildTerminated` as suppressed. `ChildTerminated` has no upstream counterpart and was added to suppression by owner decision (§5.2). Add `DeathWatchNotification` to the same arm when Stage 4c introduces it. Publish `SuppressedDeadLetter::from_message(Message::new(message), recipient.clone(), dead_letters.clone())`. The sender is the closed mailbox owner and the handling ref is the dead letters handle, matching both upstream `DeadLetterActorRef.!`'s `SuppressedDeadLetter` publication (`ActorRef.scala`, line 695) and the port's existing suppression branch in `route_undeliverable`.
   - For all other variants, publish `DeadLetter::from_message(Message::new(message), recipient.clone(), recipient)`. Both sender and recipient are the closed mailbox owner, matching upstream `DeadLetter(handle, receiver, receiver)`. `Create`, `Resume`, `Recreate`, `Suspend`, `Supervise`, and `Failed` hit this arm. Because `Resume` corresponds to upstream's child resume message (`resumeChildren`) and is not suppressed, it publishes `DeadLetter(Resume)` and the listener logs one line.
   - `Watch` and `Unwatch` never reach this function (item 2 handles them first).
   - Publication goes through the trampoline in §3, so rerouting a system message recursively from a subscriber handler never nests.
   - This assumes `SystemMessage` can be wrapped in `Message`. The enum derives `Clone + Debug` and contains `ActorRef` (plus `FailureKind` once `Recreate` and `Failed` are added), so it is expected to satisfy `Message::new`'s `Any + Send + Sync` bound. Verify with the compiler during implementation whether an explicit `Send + Sync` assertion is needed on the enum.

   **Listener wording (High 3).** Add `pub(crate) fn class_name(&self) -> &'static str` to `SystemMessage`, returning `"fraktor_actor::kernel::dispatch::system_message::<Variant>"` per variant. When `DeadLetterListener` unwraps a payload that is a `SystemMessage`, emit `class_name()` instead of `payload_type_name()`. Wrapping the enum directly would print `...::system_message::SystemMessage` for every variant and lose the variant name (Review High 3). Creating a separate wrapper struct per variant is rejected because it would break tests that extract `SystemMessage` from `DeadLetter` and existing comparisons against `Message` payloads. Adjust only the name resolution per variant.

2. Add a single entry point on `Executor` for system messages to closed mailboxes:

   ```rust
   fn route_closed_system_message(&mut self, message: SystemMessage, recipient: ActorRef)
   ```

   - Forward `Terminate`, `ChildTerminated`, and all other publishable variants to item 1.
   - Forward `Resume` to item 1 as well. Upstream `Resume` is the child resume message (`resumeChildren`, `Children.scala` lines 216 to 219 -> `InternalActorRef.resume`, `Dispatch.scala` lines 156 to 158), which maps to ported `SystemMessage::Resume`. Self-resumption is a direct `resume_mailbox` call (`executor_value.rs`, lines 580 to 585), not a message; `resumeNonRecursive()` in `finishRecreate` (`FaultHandling.scala`, line 283) corresponds to self-resumption. Do not add an arm that drops `Resume`.
   - When Stage 4c (#255) adds `Watch`, `Unwatch`, and `DeathWatchNotification` to the enum, add their arms here: `Watch` follows Decision 4 (reply with `Terminated` through `enqueue_termination`, and do not reply when watching dead letters itself), `Unwatch` is silently dropped per upstream `specialHandle` (line 671), and `DeathWatchNotification` joins the suppression arm in item 1. Because these variants do not exist in the current enum, they are unreachable in Stage 3.

   Four caller sites change:
   - `send_system` (lines 572 to 576): remove `.ok()` and pass `Err(message)` from `Mailbox::system_send` to `route_closed_system_message(message, target.clone())`. Change `&self` to `&mut self` to call it. All callers already have `&mut self` (`restart_child` line 2988, `apply_all_for_one` line 3096, `fail_supervisor` line 3170, `finish_recreate` lines 3327 and 3336). `create_now` and `stop` do not call `send_system`.
   - `stop` (line 1698): remove `.ok()` on `Mailbox::system_send(&mailbox, SystemMessage::Terminate).ok()` and pass `Err(message)` to `route_closed_system_message`.
   - `finish_terminate` (line 1748): update the direct `system_send` of `ChildTerminated` the same way. If the parent already closed, it is recorded as suppressed.
   - `queued_to_dead_letters` (lines 1979 to 2000): delete `drop(system)` (line 1990) and pass each system message returned by `close` in order to `route_closed_system_message`. Consolidate cleanup into the sequence in §5.1: read backlog via `number_of_messages()` before `close()`, route stash victims first, then after `close()` route system messages, remaining stash, and regular envelopes in order. Currently `finish_terminate` calls `stash_to_dead_letters` first (line 1743) and `queued_to_dead_letters` second (line 1744); merge both into a single `queued_to_dead_letters` call. Update `discard_stash_overflow` to accept the backlog as a parameter (§5.1). `Mailbox::close` does not touch the cell or `entry.stash`, but it drains the queue (`mailbox.rs`, lines 318 to 321), so backlog for room calculation must be read before `close()`.
   - `spawn_at`'s `Create` (line 1313) targets a freshly opened mailbox and is left unchanged. It is listed in §2.3 so it is not overlooked.
   - Closed-watcher branch in `enqueue_termination` (lines 3449 to 3450): per the DWN row in §5.3, pass `Message::new(notice)` (`Terminated`) instead of the custom notification payload to `route_undeliverable`. Although this is not a system-message entry point, it is part of suppressing notifications to closed mailboxes and belongs in the change list.

   Include these doc updates in the change list:
   - `SystemMessage` enum doc (`kernel/dispatch/system_message.rs`, lines 27 to 28): replace the statement that closed mailboxes drop messages with the upstream dead letter rule (suppressed variants route to `SuppressedDeadLetter`, others to `DeadLetter`).
   - `send_system` doc (`executor_value.rs`, lines 570 to 571): replace "drops it" with passing `Err` to `route_closed_system_message`.
   - `ActorRef::tell` rustdoc (`kernel/actor_ref/actor_ref_value.rs`, lines 84 to 92): update per §3.4.

   In Stage 3, the remaining system message variants are `Terminate`, `Resume`, and `Create` (the same set as line 1976 of the `#234` design). `Terminate` is suppressed and not logged. `Resume` and `Create` are published as `DeadLetter` and emit one log line each. §7.4 covers auditing tests whose counts may increase.

   Do not change `Mailbox`. Returning `Err` from `system_enqueue` keeps dead letter rules out of the mailbox and concentrates rerouting in the executor and `DeadLettersShared`. Although the internal structure differs from upstream, observable behavior (what is published, in what form, and in what order) matches the table in §5.3.

   In Stage 3, zero messages with an upstream message counterpart are silently dropped. `Resume` to a closed mailbox routes as `DeadLetter(Resume)` and logs one line. The only silent drops are upstream `Unwatch` (added in Stage 4c) and full system shutdown (`stop_all`, Decision 3, §5.5). #297 closes with the mapping table in §5.3, with no cases excluded from the count.

### 5.5 Out of scope: discarding in `stop_all`

This design does not change `Executor::stop_all`'s bulk discard of `close` results. During full system shutdown, the event stream that dead letters publishes to is itself shutting down, and publishing there conflicts with the behavior fixed in pull request #295 (and pinned by regression tests) that a terminated system drops refused envelopes. Normal per-actor termination goes through `queued_to_dead_letters` and aligns with upstream in §5.4. The owner decided to keep discarding during `stop_all` rather than mirroring upstream `cleanUp` (§6, Decision 3).

## 6. Owner decisions (2026-11-27)

The owner decided all semantic choices on 2026-11-27. Implementation follows these decisions; changing any of them requires a new owner decision. Decision 6 was updated after the re-review (2026-11-27 14:4x) to reinterpret `Resume`: a `Resume` remaining in a closed mailbox is published as `DeadLetter(Resume)` and is not suppressed.

1. Adopt the trampoline. As described in Candidate 1 (§3.1), nested letters drain in FIFO order and the subscriber set is resolved when drained. The shift from depth-first to per-publication FIFO and the deferred subscriber-set resolution are accepted as resolving a structural mismatch. The kernel port `DeadLetterTrampoline` defines the interface, the std adaptor provides the per-thread implementation, and the kernel default provides the single-threaded implementation (§3.1).
2. Do not add a depth cap. Upstream has no cap, and dropping letters past a cap is rejected.
3. Discard remainders after `stop_all`. System messages and regular envelopes left in mailboxes closed during full system shutdown are dropped as before rather than routed to dead letters (§5.5).
4. In Stage 4c when `Watch` is added to ported `SystemMessage`, reply to a `Watch` on a closed mailbox with `Terminated` via the existing `enqueue_termination` path (`existence_confirmed = false`, `address_terminated = false`). Do not reply with a `DeathWatchNotification` system message yet; that switch is added to the completion criteria of issue #255 (Stage 4c) once system-message delivery lands. Because `Watch` is not in the enum at the `origin/main` baseline, this reply path does not run in Stage 3.
5. Suppress `ChildTerminated`. Publish it as `SuppressedDeadLetter` rather than `DeadLetter`. The owner changed this from the initial draft (which published it as unsuppressed `DeadLetter`) to align with upstream `DeathWatchNotification`, which carries child termination and is suppressed (§5.2).
6. Drain termination cleanup in the order: overflow -> system messages -> stash -> regular queue envelopes. `queued_to_dead_letters` reads the queue backlog before `close()`, routes stash victims first, and after `close()` routes system messages, remaining stash, and envelopes (§5.1). This matches upstream, where `postStop`'s `unstashAll` routes overflow first and pushes stash to the queue head, then `Mailbox.cleanUp` drains system messages before `messageQueue.cleanUp`. `Resume` corresponds to upstream's child resume message (`resumeChildren`) and is published as `DeadLetter(Resume)` without suppression (§5.3, §5.4). Consequently, Stage 3 cleanup may emit more system-message dead letters: the remaining variants are `Terminate`, `Resume`, and `Create`, where `Terminate` is suppressed and `Resume` and `Create` emit one log line each. Aligning upstream's order for remaining system messages popped in the same `systemDrain` batch as `Terminate` (`Mailbox.scala`, lines 322 to 341) after queue cleanup is deferred to Stage 4c when `process_all_system_messages` becomes batched (§5.1 table).

As an additional item not originally listed in this section, the owner also confirmed `Unwatch` on a closed mailbox: silently drop it without publishing a `DeadLetter`, matching upstream (§5.1 item 3, §5.3 table). Add this arm to §5.4 item 2 when Stage 4c introduces `Unwatch`.

## 7. Surface required for tests

The test owner (Opus) writes red tests first using only the surface listed in this section. Do not invent new APIs for testing. §5.4 adds two `pub(crate)` methods. §3.1 adds four public items (`DeadLetterTrampoline`, adaptor `SenderThreadTrampoline`, `ActorSystem::with_dead_letter_trampoline`, and `ActorSystem::set_dead_letter_trampoline`), which are assembly hooks like `with_failure_catcher` and add no semantic guarantees. §7.1 uses `with_dead_letter_trampoline` to install `SenderThreadTrampoline` explicitly because the default `SharedTrampoline` alone does not exercise the std implementation.

### 7.1 Tests for #296 Medium 1 (public surface only)

Place these tests exclusively in a new file `crates/actor/bundle/tests/dead_letters_trampoline_test.rs`. Do not add them to the existing `dead_letters_on_sender_thread_test.rs`. On current code, 1000 resends abort the entire process with `fatal runtime error: stack overflow, aborting` (`SIGABRT`), which would prevent existing tests in the same binary from reporting results (Review Medium 5). While red, run only this file, such as `cargo test --test dead_letters_trampoline_test`. Use existing public APIs (`ActorSystem`, `function_ref`, event stream subscription, `ActorRef::tell`) plus §3.1's `ActorSystem::with_dead_letter_trampoline` and adaptor `SenderThreadTrampoline`. Construct the system with `ActorSystem::with_dead_letter_trampoline(name, boundary, Arc::new(SenderThreadTrampoline::new()))`. Although the default `SharedTrampoline` produces the same single-threaded result, installing `SenderThreadTrampoline` explicitly verifies the std implementation (TLS flag, queue, and `try_with`).

- The subscriber handler inspects the sequence number in the received `DeadLetter` payload and, if it is less than 1000, sends the incremented number to the captured stopped actor's `ActorRef` via `tell`. Existing `function_ref` closures suffice for capturing `ActorRef`; no new API is needed.
- Verify four facts: 1000 resends complete without stack overflow; the subscriber receives all 1001 letters; sequence numbers arrive in order from 0 through 1000; every handler runs on the outermost `tell` thread and all 1001 letters have arrived by the time `tell` returns (without calling `run_until_idle`).
- Use an integer (`u32`) rather than a string for the sequence payload so string-based suppression checks cannot interfere with what is being tested.
- Run the resend loop on a thread with an explicit stack size via `std::thread::Builder::new().stack_size(...)` so the overflow threshold is independent of the host environment. While red, that thread overflows and aborts the process, but separating the test file isolates other test binaries.

### 7.2 Tests for #297 (primarily kernel unit tests)

At the `origin/main` baseline, `SystemMessage` is `pub(crate)` (`dispatch.rs`, line 69). It was `pub` at review commit `a2eb669`, then reverted to `pub(crate)` by #279 (`661af21`). Because integration tests cannot construct it, place red tests in kernel unit tests.

- Tests for `Executor::route_closed_system_message`, `send_system`, `stop`, `finish_terminate`, and `queued_to_dead_letters` (`kernel/executor/executor_value_test.rs`): reuse the existing `death_watch_executor` and `record_dead_letters` setup. Because `record_dead_letters` reads payloads as `&'static str`, add a recorder in the same file that reads `DeadLetter` payloads as `SystemMessage`. Verify that `Resume` to a closed mailbox is recorded as `DeadLetter(Resume, target, target)` and produces one `Message [...Resume]` listener log line; that `Create` is recorded as `DeadLetter(Create, target, target)`; that `Terminate` and `ChildTerminated` are recorded as `SuppressedDeadLetter`; and that system messages left at termination drain through `queued_to_dead_letters` in the order overflow -> system -> stash -> envelopes. For `Terminate` and `ChildTerminated`, test not only direct calls to `route_closed_system_message`, but also the direct `system_send` paths in `stop` (line 1698) and `finish_terminate` (line 1748), because direct calls alone do not cover the caller-site fixes.
- Tests for `DeadLettersShared::route_system_undeliverable`: no dedicated test file exists yet (`kernel/actor/dead_letters_shared_test.rs` is absent). Add `#[cfg(test)] #[path = "dead_letters_shared_test.rs"] mod tests;` to `dead_letters_shared.rs`, create an `EventStreamBus::new()`, call `shared.set_bus(bus.downgrade())`, subscribe a recording function ref to `EventClass::any()`, and inspect the event types and payloads published by `route_system_undeliverable`. Build one executor to create the function ref via `Executor::function_ref`.
- Tests for listener wording (High 3): `kernel/event/` also lacks a unit test for `dead_letter_listener`. Add `#[cfg(test)] #[path = "dead_letter_listener_test.rs"] mod tests;` to `dead_letter_listener.rs` and pass `AnyDeadLetter::DeadLetter(&dead)` to `DeadLetterListener::new` and `on_event` (`on_event` takes `&AnyDeadLetter`, so wrap `DeadLetter` in `AnyDeadLetter::DeadLetter`). Construct `dead` with `DeadLetter::from_message(Message::new(SystemMessage::Create), target.clone(), target)` and verify the returned line contains `[fraktor_actor::kernel::dispatch::system_message::Create]`. Although integration tests cannot construct `pub(crate)` `SystemMessage`, in-crate unit tests such as `executor_value_test.rs` and `mailbox_run_test.rs` can.
- Because `Watch` and `Unwatch` are absent from the Stage 3 enum, add their tests in Stage 4c and verify Decision 4's reply in integration tests then.
- Write an integration test only if the public API can trigger a case where a system message remains during stopped-actor cleanup (not the race where stop overtakes a `Resume` sent to a child). If the public API cannot trigger it, state at the top of the unit test file why unit tests suffice (`SystemMessage` is internal to the kernel).

### 7.3 Bounded-full path test

Refusal due to a full mailbox goes through the same `route_refused` path as refusal due to a closed mailbox. Because `spawn_at` creates an `UnboundedQueue` (line 1289), the public `ActorSystem` API cannot construct a queue that refuses on full. Enabling bounded queues in production belongs to Stage 5 (#256). Stash overflow, on the other hand, can already occur through the public API via `DispatchSettings` mailbox capacity (`entry.capacities`, line 1283); §5.1 victims and the existing `bounded_stash_stop_counts_the_queued_backlog_against_the_mailbox_capacity` cover that, which is separate from envelopes refused by a full queue.

- If #256 lands first, put the full-mailbox test in #256, ideally in the same file as the sender-thread tests. Verify that when a bounded mailbox of capacity 1 is full, a second send flows to dead letters on the sender's thread and subscribers have received it when `tell` returns.
- If this issue lands before #256, limit the test to a kernel unit test using `BoundedQueue` and `Mailbox::for_actor` (with the mandatory route from §4.1), verifying that the route receives the refused envelope. Document in the test file that the public-API test is left to #256.

### 7.4 Auditing existing tests that rely on silent drops

Run this audit before implementation. The audit itself is part of the test owner's work.

1. List every test under `crates/actor/bundle/tests` and unit tests under `src` that asserts dead letter counts (both `DeadLetter` / `SuppressedDeadLetter` subscriptions and dead letter log output).
2. Mark tests that exercise failure/supervision flows (including suspend and resume) or actor termination cleanup. After §5.4, `Resume` remaining in a closed mailbox publishes `DeadLetter(Resume)`, so counts may increase. Existing tests `tests/ticket669_spec.rs::be_able_to_reply_on_failure_during_pre_restart` and `tests/supervision_all_for_one_regression.rs::sibling_restart_hook_cannot_stop_the_failed_child_before_its_reply` pass through the path where stop overtakes a `Resume` sent to a child and leaves it in a closed mailbox. Counts can change when `DeadLetter(Resume)` increases, when `DeadLetter(Create)` overtaken by stop increases, or when a `watch_with` notification to a closed watcher changes from `DeadLetter(custom)` to `SuppressedDeadLetter`.
3. For each test whose count changes, check whether the delta matches the table in §5.3. Update expectations if it matches; treat it as an implementation bug if it does not. Never adjust expectations silently.

## 8. Implementation plan (after this design)

1. The test owner writes the red tests in §7 (including the #296 trampoline, #297 system messages, and strengthening the weak assertion in §4.2).
2. The owner decisions in §6 (2026-11-27) are already reflected in this document. Proceed according to those decisions. Confirm Decision 5 (`ChildTerminated` suppression) and Decision 4 (`Watch` replies with `Terminated` in Stage 4c, with the system-message form tracked in #255 Stage 4c completion criteria) up front because both affect tests and implementation.
3. Implement in this order: trampoline (kernel port, adaptor per-thread implementation, `ActorSystem` entry points), removing the fallback path and unifying `deliver`, system-message rerouting (`send_system`, `queued_to_dead_letters`, and cleanup order), `SystemMessage::class_name` and listener wording, and updating rustdoc and comments. Deduplicating state, consolidating extraction, removing unnecessary clones, and removing historical comments are already complete in #305 (`9db2732`) on `origin/main`. Passing all required CI checks is the completion criterion (for issues #296 and #297).

## 9. Upstream references

- `dispatch/Mailboxes.scala`: dead letter mailbox definition (lines 54 to 66; `systemEnqueue` at lines 62 to 63 sends `deadLetters ! DeadLetter(handle, receiver, receiver)`, and `enqueue` calls `onDeadLetterMailboxEnqueue` at lines 69 to 73, which drops `DeadLetter` payloads).
- `dispatch/Mailbox.scala`: `systemEnqueue` (lines 500 to 512) rerouting to the dead letter mailbox when closed, `cleanUp` (lines 354 to 369) draining system messages before `messageQueue.cleanUp`, and `processAllSystemMessages` (lines 303 to 347; remainder at lines 322 to 341) sending remaining messages through `dlm.systemEnqueue`.
- `actor/Stash.scala`: `UnrestrictedStash.postStop` (lines 99 to 101), `unstashAll` (lines 226, 244 to 251), and `enqueueFirst` (lines 270 to 276) returning stashed messages to the head of the queue.
- `actor/dungeon/Children.scala` and `actor/dungeon/Dispatch.scala`: `resumeChildren` (lines 216 to 219) sending `Resume` to children (`Dispatch.scala`, lines 156 to 158).
- `actor/dungeon/FaultHandling.scala`: `finishRecreate` (line 278 onward; `resumeNonRecursive()` at line 283) and `finishTerminate` (lines 247 to 276; `aroundPostStop` at line 254, `dispatcher.detach` at line 261).
- `dispatch/AbstractDispatcher.scala`: `unregister` (lines 279 to 285) calling `mailbox.cleanUp()` (line 284).
- `actor/ActorRef.scala`: definitions of `DeadLetter`, `SuppressedDeadLetter`, and `DeadLetterSuppression`, plus special handling in `DeadLetterActorRef.!` and `EmptyLocalActorRef.specialHandle` (`Watch` reply, `Unwatch` drop, suppressed publication).
- `dispatch/sysmsg/SystemMessage.scala`: system message variants and the fact that only `Terminate` and `DeathWatchNotification` implement `DeadLetterSuppression`.
- `event/DeadLetterListener.scala`: `unwrapped.getClass.getName` in `logDeadLetter` (lines 139 to 140) and the fact that suppressed letters are not counted in logs.

## 10. Change log (2026-11-27 revision)

This section records changes made in response to the independent review (`pr298-design-review.md`), the re-review (`pr298-design-rereview.md`), and the owner's revised decisions, along with reasons for findings not adopted. This is a change log, not an implementation sequence (see §8 for the sequence).

### Owner's revised decisions (after re-review)

- High 1 (`Resume`): the re-review showed the original premise was inverted, so the owner revised the decision on 2026-11-27. Ported `SystemMessage::Resume` is upstream's child resume message (`resumeChildren`, `Children.scala` lines 216 to 219 -> `Dispatch.scala` lines 156 to 158), while self-resumption is a direct `resume_mailbox` call. A `Resume` left in a closed mailbox is published as `DeadLetter(Resume)` without suppression, and the listener logs one line. Aligned §5.3 table, §5.2, §5.4, Decision 6, §7.2, and §7.4 accordingly. Withdrew the earlier draft's claims of "no upstream message counterpart" and "drop on closed mailbox".
- High 4 (cleanup order): kept the order overflow -> system messages -> stash -> envelopes. Because calling `close()` first drains the queue and changes `discard_stash_overflow`'s room calculation (`number_of_messages()`), updated the sequence to read backlog before `close()` (§5.1). Documented that the existing bounded test `bounded_stash_stop_counts_the_queued_backlog_against_the_mailbox_capacity` (`actor_with_bounded_stash_spec.rs`, lines 277 to 296) stays green. Split §5.1 row 1 into `Executor::unstash_all`'s `discard_stash_overflow` path and the alternate `stash_to_dead_letters` path.
- Decision 6: standardized Stage 3 remaining system messages as `Terminate`, `Resume`, and `Create`, noting that `Resume` and `Create` each emit one `DeadLetter` log line (counts may increase).

### Decisions made by the design owner

- Re-review 3 (entry points): added direct `system_send` calls in `stop` (line 1698) and `finish_terminate` (line 1748) alongside `send_system` to the change list. Added the "drop" wording in the `SystemMessage` enum doc (`system_message.rs`, lines 27 to 28) and `send_system` doc (`executor_value.rs`, lines 570 to 571) to the doc updates.
- Re-review 4 (trampoline): because the kernel default `SharedTrampoline` is a per-system instance, the "per-thread, system-agnostic queue" claim does not hold for the default. Split §3.1 and §3.3 between the kernel default and std `SenderThreadTrampoline`. Documented the std wiring paths (`FraktorSpec` and the #234 multithreaded std constructor) and made `DeadLetterTrampoline`, `SenderThreadTrampoline`, `ActorSystem::with_dead_letter_trampoline`, and `ActorSystem::set_dead_letter_trampoline` `pub` (updating the count in §7). Changed `DeadLettersShared`'s trampoline field to `spin::Mutex<Option<...>>`, made `new` take no arguments, had `Executor::new` install the default, and let `with_dead_letter_trampoline` / `set_dead_letter_trampoline` replace it later. Added one sentence stating the assumption when `no_std` interrupts interact with the lock.
- Re-review 5 (Quint): `sendSys` in `actor_termination.qnt` (lines 193 to 195) counts every `Sys` (including `Resume`) sent to a closed mailbox in `sysDead`. Keeping it as-is matches the design that publishes `Resume` as `DeadLetter`. Suppression, wording, and ordering are outside the model. Added one sentence each in §3, §5.1, and §5.2 stating what each `.qnt` file preserves (no spec changes).
- High 2 (std in kernel): rejected placing `#[cfg(feature = "std")]` and `std::thread_local!` in the kernel. Placed the `DeadLetterTrampoline` port in the kernel and `SenderThreadTrampoline` with `thread_local!` in the std adaptor. The kernel default `SharedTrampoline` targets single-threaded environments and drains iteratively, so the #296 stack overflow is fixed even under `no_std`. Withdrew the earlier draft's citations of `kernel/sync/counts.rs` and `adaptor/ask_driver.rs` as precedents.
- High 3 (log wording): kept `SystemMessage::class_name` from the previous draft and noted in §5.3 that the label uses the port's namespace rather than matching upstream's literal string.
- Medium 1 to Medium 5, Low 1 to Low 2: retained the fixes from the prior revision. For Medium 4's rustdoc, explicitly named lines 84 to 92 of `tell` at HEAD for rewriting. For Low 4, narrowed "system-agnostic queue" to the std implementation only (Re-review 4).
- Low 3: removed the separate `Resume` branch in §5.4 item 2 and routed `Resume` to item 1.

### Line number and reference updates (Re-review 7)

Re-verified against Pekko v2.0.0 and HEAD: `Mailboxes.scala` 54 to 66 (`systemEnqueue` 62 to 63); `Mailbox.scala` `systemEnqueue` 500 to 512, `cleanUp` 354 to 369, `processAllSystemMessages` 303 to 347 (remainder 322 to 341), `enqueueFirst` unbounded 620 and bounded overflow 642 to 650; `Stash.scala` 244 to 251; `AbstractDispatcher.scala` 279 to 285; `FaultHandling.scala` `finishTerminate` 247 to 276 and `finishRecreate` `resumeNonRecursive()` 283; `deliver` `Err(refused)` 2839 to 2843; `send_system` callers `restart_child` (2988), `apply_all_for_one` (3096), `fail_supervisor` (3170), `finish_recreate` (3327, 3336); `Mailbox::for_actor` in `spawn_at` (1291) and `mailbox_run_test.rs:418`; `ActorRef::for_mailbox` in `spawn_at` (1295). Updated §2, §5, and §9 with these values.

### Still out of scope

- The separate review finding (that upstream `Kill` does not implement `DeadLetterSuppression`, while the port's `dead_letters_shared.rs` suppresses `"Kill"`) is not touched in this design. Verify it in a separate issue.
