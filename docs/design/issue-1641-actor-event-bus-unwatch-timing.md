# `#1641` Verification of `ActorEventBus` Unwatch Timing Against Upstream v2.0.0 and Observable Differences

English | [日本語](./issue-1641-actor-event-bus-unwatch-timing.ja.md)

- Target issue: [#1641](https://github.com/fraktor-io/fraktor-rs/issues/1641)
- Authoring system/model: `antigravity / gemini-4-neon-medium`
- Upstream reference: Apache Pekko `v2.0.0` (commit `879512455865e4a81433c8c96fd11c2b95c5bd7d`)
- RED tests: `crates/fraktor-actor/tests/actor_event_bus_unwatch_timing_test.rs`

---

## 1. Upstream Pekko v2.0.0 vs. fraktor (`file:line`)

| Operation / behavior | Upstream Pekko `v2.0.0` implementation (`file:line`) | fraktor (`origin/main` `d5fe88250`) |
| :--- | :--- | :--- |
| `subscribe(X, A)` followed by `subscribe(X, B)` | `EventBus.scala:309-330, 419-422`: Sends `Register(X, seqNr)` on every successful CAS. `ActorClassificationUnsubscriber.scala:44-50` logs `registered watch for X in <bus>` and calls `context.watch(X)` each time. Because `watching` in `DeathWatch.scala:36-47` is a set (no reference count), the second `watch(X)` is a no-op. | `actor_event_bus.rs:140-158`: `SharedSubscriptions::watch(&X)` returns `true` only on the first unwatched subscription, so the `registered watch` debug event is emitted only once. |
| `unsubscribe(X, A)` while subscription `B` remains | `EventBus.scala:366-383, 427-430`: Without checking for other pairs, unconditionally sends `Unregister(X, seqNr)` on every successful CAS. `ActorClassificationUnsubscriber.scala:55-61` immediately logs `unregistered watch of X in <bus>` and calls `context.unwatch(X)`. `DeathWatch.scala:68-77` removes `X` via `watching -= X`, unwatching immediately. | `actor_event_bus.rs:166-177`: Checks `!self.subscriptions.holds_subscription_of(subscriber)` and neither unwatches nor logs `unregistered watch` while any other subscription remains. |
| `X` stops afterward and `publish(event(B))` is called | Because `ActorClassificationUnsubscriber` already unwatched `X`, it never receives `Terminated(X)` (`ActorClassificationUnsubscriber.scala:66-73` never fires). As a result, `(B, X)` remains in `mappings`, `publish(event(B))` sends `X ! event` (`EventBus.scala:398`) to the stopped `X` producing a **`DeadLetter`**, and `unsubscribe(X, B)` returns **`true`**. | Because `X` is still watched, the termination callback (`actor_event_bus.rs:104-119`) fires and removes `(B, X)`. `publish(event(B))` emits no `DeadLetter`, and `unsubscribe(X, B)` returns **`false`**. |
| Upstream `EventBusSpec.scala` | `EventBusSpec.scala:248-280`: The test is named `"must unregister subscriber only after it unsubscribes from all of it's subscriptions"`, but it does not assert that `unregistered watch` is absent right after `unsubscribe(subs, a1)`. It only runs `fishForMessage` for `unregistered watch` after `unsubscribe(subs, a2)`, so the test passes even though the implementation emits it during `a1` unsubscription. | `crates/fraktor-actor/tests/event_bus_spec.rs:962-1002`: Implements and verifies the behavior described by the upstream spec name (unwatching only when the last pair is removed). |

---

## 2. User-observable differences (Conclusion: **differences exist**)

Two **directly user-observable differences** (plus a debug event count difference) exist between upstream Pekko `v2.0.0` and fraktor:

1. **Debug event timing on partial unsubscribe**: After `subscribe(X, A)` and `subscribe(X, B)`, calling `unsubscribe(X, A)` emits `Debug("unregistered watch of <X> in <bus>")` to `event_stream` in upstream, whereas fraktor does not.
2. **Stale subscription and `DeadLetter` when the subscriber stops after partial unsubscribe**: Stopping `X` after `unsubscribe(X, A)` and calling `publish(event(B))` leaves `(B, X)` registered in upstream, delivering to stopped `X`, emitting a `DeadLetter`, and making `unsubscribe(X, B)` return `true`. In fraktor, stopping `X` removes `(B, X)`, no `DeadLetter` is emitted, and `unsubscribe(X, B)` returns `false`.

---

## 3. RED tests demonstrating the differences

`crates/fraktor-actor/tests/actor_event_bus_unwatch_timing_test.rs` contains two RED tests, one for each observable difference (implementation unchanged):

1. `partial_unsubscribe_emits_unregistered_watch_debug_immediately_as_in_pekko`
2. `termination_after_partial_unsubscribe_leaves_remaining_subscription_and_dead_letters_as_in_pekko`

### Measured results

- `cargo test -p fraktor-actor --test actor_event_bus_unwatch_timing_red_test` (`heavy-queue run --priority bug:#1641`): `0 passed; 2 failed` (0.50s), confirming both RED cases as expected.
  - `partial_unsubscribe_emits_unregistered_watch_debug_immediately_as_in_pekko`: Failed with `timeout (500ms) during fishForMessage` because `unregistered watch` was not emitted after partial unsubscribe.
  - `termination_after_partial_unsubscribe_leaves_remaining_subscription_and_dead_letters_as_in_pekko`: Failed because `(a2, subs)` was removed on stop, making `bus.unsubscribe(&subs, &a2)` return `false`.
- `uv run python3 scripts/check_src_hygiene.py`: `checked 779 file(s), 0 violation(s)`.

### Live observation on upstream Pekko `v2.0.0` (`sbt` / Corretto 21)

Checked out `v2.0.0` (commit `9fbd2283b1`) from `~/Sources/github.com/j5ik2o/pekko` into a temporary worktree, added one verification case to `ActorEventBusSpec`, and ran `heavy-queue run --priority bug:#1641 -- mise exec java@corretto-21.0.13.1.2 -- sbt "actor-tests/testOnly org.apache.pekko.event.ActorEventBusSpec -- -z 1641"`:

```text
[info] ActorEventBusSpec:
Coroner Thread Count starts at 16 in org.apache.pekko.event.ActorEventBusSpec
[info] ActorEventBus
[OBS-0] unsubscribe(X, A) = true
[OBS-1] debug right after partial unsubscribe(X, A): Debug(ActorClassificationUnsubscriber,class org.apache.pekko.event.ActorClassificationUnsubscriber,unregistered watch of Actor[pekko://ActorEventBusSpec/user/$d#-1018282347] in org.apache.pekko.event.ActorEventBusSpec$MyActorEventBus@64e7c5a4)
[OBS-2] deadLetter after X stopped and publish(B): DeadLetter(Notification(Actor[pekko://ActorEventBusSpec/user/$c#1886746805],42),Actor[pekko://ActorEventBusSpec/deadLetters],Actor[pekko://ActorEventBusSpec/user/$d#-1018282347])
[OBS-3] unsubscribe(X, B) after X stopped = true
[WARN] [12/07/2026 06:34:11.680] [ActorEventBusSpec-pekko.actor.default-dispatcher-6] [pekko://ActorEventBusSpec/user/$d] received dead letter: Notification(Actor[pekko://ActorEventBusSpec/user/$c#1886746805],42)
[info] - observe unwatch timing on partial unsubscribe (#1641 verification) (44 milliseconds)
[info] Run completed in 2 seconds, 208 milliseconds.
[info] Total number of tests run: 1
[info] Suites: completed 1, aborted 0
[info] Tests: succeeded 1, failed 0, canceled 0, ignored 0, pending 0
[info] All tests passed.
```

This live run on upstream `v2.0.0` directly confirmed all three points: (1) `Debug("unregistered watch of ...")` is emitted immediately after partial `unsubscribe(X, A)`, (2) publishing to `B` after `X` stops emits a `DeadLetter`, and (3) `unsubscribe(X, B)` after `X` stops returns `true`.

---

## 4. Input for `#1641` policy decision

- Upstream Pekko `v2.0.0` contradicts its own spec name (`"must unregister subscriber only after it unsubscribes from all of it's subscriptions"`), unwatching on partial unsubscribe and leaking stopped-subscriber entries that emit `DeadLetter`s.
- **If matching upstream implementation**: Adopt these two RED tests as acceptance criteria, remove the `!holds_subscription_of` check at `actor_event_bus.rs:171`, and update the `watched` rule in `actor_event_bus_order.qnt`.
- **If keeping the upstream spec name (current fraktor behavior)**: Record this as an intentional divergence in `docs/pekko-differences/`, citing the `file:line` references from this investigation.
