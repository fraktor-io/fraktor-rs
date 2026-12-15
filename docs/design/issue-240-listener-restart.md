# #240 Stop only the DeadLetterListener that reached its limit

English | [日本語](./issue-240-listener-restart.ja.md)

## 1. Current design

The listener that receives the event decides to stop, while the target actually stopped is determined when the envelope is delivered. The Rust line numbers below refer to commit `30aaafb` after merging #472.

1. `ActorSystem::with_setup` starts the listener at startup according to configuration (`actor_system_value.rs:158`). An explicit `ActorSystem::start_dead_letter_listener` unsubscribes and stops the previous listener before registering a new one (`actor_system_value.rs:602-623`).
2. When the first listener reaches its limit, the handler created by `Executor::start_dead_letter_listener` emits the final `Info` log and posts `StopDeadLetterListener` to the boundary (`executor_value.rs:1034-1062`). This type has no fields (`executor_value.rs:350`), and both the recipient and sender of the envelope are `dead_letters`.
3. If an explicit start replaces the listener before delivery, the first listener stops and `Executor::dead_letter_listener: Option<ActorRef>` holds the second listener (`executor_value.rs:537, 845-846, 1064`). The envelope posted before the replacement remains in the boundary.
4. When `Executor::deliver` dequeues that envelope, it calls `take()` on the current slot value and stops the second listener (`executor_value.rs:4143-4150`). Logging stops for subsequent dead letters. If the setup listener reaches its limit first, a single explicit start triggers the same sequence.

## 2. What Pekko stops

Pekko v2.0.0 keeps one system log listener and creates it at startup when enabled (`actor/ActorSystem.scala:844,1099-1100`). The listener subscribes itself to three event types and unsubscribes itself on termination (`event/DeadLetterListener.scala:57-61,69-70`). When it reaches a finite limit with no suspension duration configured, it logs the final entry and calls `context.stop(self)` (`event/DeadLetterListener.scala:82-88,98-108`). Only that actor is stopped. Pekko uses neither a stop envelope nor a generation counter for this decision.

Upstream `actor-tests/.../actor/DeadLetterSuspensionSpec.scala:70-84,85-101` tests the case with a finite suspension duration. It observes the fourth log entry once and resumes logging on the seventh entry after the duration elapses. That configuration selects the suspension behavior (`DeadLetterListener.scala:111-119`). Regression testing for self-stop across replacement uses fraktor's public API.

## 3. Attach the start generation to the stop notice

Add a private `dead_letter_listener_generation: u64` field to `Executor` initialized to 0. Each call to `Executor::start_dead_letter_listener` advances the generation with `checked_add(1)` and copies the resulting value into the handler. At the upper limit, do not reuse generations; fail at start time instead. Do not reset the counter when the slot becomes empty. Both setup and explicit start share this numbering path.

Define the stop notice as `StopDeadLetterListener { generation: u64 }`. The handler emits the final log under the existing condition and calls `post_boundary.post` with its own generation. `Executor::deliver` dequeues the notice, calls `take_dead_letter_listener()` only when the generation matches the current value, and passes the extracted reference to `self.stop(&listener)`. Notices with a mismatched generation or targeting an empty slot still return `true` as delivered. Any number of stale or duplicate notices leave the new slot intact.

Following D1 of #472, an explicit start keeps the existing order: fetch the previous reference, call `unsubscribe_all`, stop it, create the new reference, and subscribe. Subscription happens after releasing the executor lock. Following the ownership rules of #234, `Executor` owns both the reference slot and the generation. Only the generation value is passed into the handler that runs on the sender thread; no executor borrow, strong reference to the listener itself, or shared counter is added.

## 4. Cost and measurement of Path 2

In `dead_letters_shared.rs:115-125,159,177,188,202`, classifying each regular payload acquires `suppression.lock()` once and looks up the type in the registry. `Kill` and `"PoisonPill"` are checked beforehand, and the dedicated system-message path bypasses this lookup. `publish` reads the subscribers via `bus.get()`, and when configured acquires `trampoline.lock()` once to clone the current value (`dead_letters_shared.rs:236-245`). It releases the lock before delivering. Classifying and publishing one regular undelivered message takes two separate spin locks once each.

The registry overhead reported in the #230 review was about 0 to 3 ns/message on a single thread. That figure excludes post-#472 measurements and trampoline cost. When measuring, use a release build with fixed regular unregistered type, registry entry count, subscribers, trampoline configuration, and total message count. Measure first on one thread, then with multiple senders sharing the same registry and trampoline. In comparison builds, keep the registered entries and delivery results identical, changing only how the registry is read first and then only how the trampoline is read. After warmup, alternate runs of the current and comparison builds, verify delivered counts, and report ns/message (elapsed time divided by total count) per thread count along with the median and range across iterations. Do not set a pass/fail threshold on speed.

## 5. Handoff notes

**For the test author.** Configure both listeners with the equivalent of `DeadLetterLogLimit::Count(1)` and suspension duration `None`, and count `Info` logs for the target event. Even after observing the first listener's final log, do not advance the boundary until the stop notice is delivered. In each case, start the second listener, drain the boundary, send one regular dead letter, and measure the delta in log count before and after. The observed baseline values and expected values are listed below.

| When the second listener starts | Current delta | Expected delta |
| --- | ---: | ---: |
| First stop notice is queued for delivery | 0 | 1 |
| First listener has not reached its limit yet | 1 | 1 |
| First stop notice has already been delivered | 1 | 1 |

Existing `dead_letter_routing_property_test.rs:413-432` checks that `Terminated.target()` matches the active listener's own reference after it reaches its limit. Combining that check with the table above also catches an implementation that drops stop notices unconditionally.

**For the implementer.** Section 3 modifies `Executor` initialization, `Executor::start_dead_letter_listener`, the internal `StopDeadLetterListener` message, and `Executor::deliver`. Compare the generation before calling `take`. Use the existing `ActorSystem::start_dead_letter_listener` for unsubscribing and stopping on replacement.

## 6. Pekko differences list

`docs/pekko-differences/` has no entry for #240. Path 1 is a regression where the exposed replacement operation stops the wrong self-stop target, and this fix restores Pekko's self-stop contract. Replacement via explicit start is already recorded in the existing #441 entry. Path 2 addresses runtime cost for producing the same delivery outcome. Because neither introduces a new semantic difference, add no entry to the list.
