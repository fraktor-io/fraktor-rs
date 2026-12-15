# Starting termination from an escaped delivery panic (#737)

English | [日本語](./issue-737-fatal-delivery.ja.md)

Pekko v2.0.0's `ActorSystem` installs an uncaught exception handler on its dedicated thread factory. When a fatal exception reaches that handler, it calls `System.exit(-1)` if configured `on`, or `terminate()` immediately if configured `off`. `terminate()` starts shutdown and returns `whenTerminated`. The default is `on`. [ActorSystem.scala:875-927](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L875-L927) · [ActorSystem.scala:1120-1135](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1120-L1135) · [reference.conf:88-90](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/resources/reference.conf#L88-L90)

| Delivery context | Pekko uncaught handler | fraktor as of #738 |
|---|---|---|
| Reusing the same system's execution permit | Exits the process on `on`, or terminates the system on `off`, when a fatal exception reaches the handler. | Inner `Executor::lend` does not catch unwinding. Because an outer run remains active, `run_task` does not set `fatal_delivery`, and an outer actor catcher can catch the panic. |
| Driving system B from system A's `receive` | Applies the setting of the system that registered the handler to exit the process or terminate that system. | Even after releasing B's permit, A's permit stays held. `holds_no_permit` is `false`, so B's setting does not apply. |
| During system termination | Even during shutdown, the handler still attempts process exit on `on` and calls `terminate()` on `off`. | `mark_fatal_delivery` does not set the flag while `terminate_system` is running, while termination is reserved, or while `/system` waits on termination hooks. |
| `no_std` | The JVM invokes `on` and `off` handling through the uncaught handler. | #759 made execution contexts distinguishable, but `settle_unwind` has no panic-catching implementation, so neither the hook nor immediate shutdown starts. In unwinding environments, the next drive sees `fatal` and closes the system. |

Pekko triggers from a thread's uncaught handler; having one thread hold execution permits for multiple systems is specific to fraktor's driving model. Fraktor treats a delivery panic that escapes #738's `FailureCatcher` as a fatal failure of the delivering system, applying that system's setting before an outer actor catcher can catch the same value.

## Firing on the driven system

When `run_task` unwinds, that system's `ExecutorState` records the delivery failure. Both `lend` and `try_lend` (whether acquiring a fresh permit or reusing one) pick up the flag when driving unwinds. At that point the failed `MailboxRun`'s cell and reservation are already returned. Release the short lock on the state table before invoking the boundary hook. `FatalErrorSettings` and `ShardBoundary` keep their existing signatures.

Both the `off` case and an `on` hook that returns leave the same termination request. Recording the request runs only once, so propagating the same panic to outer frames of the same system does not repeat the hook. During re-entry, because the outer `receive` still holds its cell, termination proceeds only after that cell is returned. Permits held for another system do not block terminating the target system. System termination callbacks run after releasing the target execution permit, and the original panic propagates back to the caller.

From a termination reservation or `/system` hook wait, advance `terminate_system`. When a panic escapes directly from synchronous termination driving, some actors are mid-shutdown; close the remaining paths without calling `post_stop` twice, then complete registered system termination callbacks and `when_terminated`. If a hook wait still has no reply, wait for completion as in normal termination.

Invoking the hook only after all outermost permits return lets an outer catcher in the same system preempt it. Releasing and reacquiring the permit would let another driver observe intermediate state. Keep per-system permits held during handling, and invoke external termination callbacks only after exiting both the short state-table lock and the execution permit.

## Remaining `no_std` difference

`catch_unwind` catches only `std` unwinding. Under `panic = "abort"`, unwinding `Drop` does not run. Even when unwinding is enabled, panicking inside `Drop` during a boundary hook or another actor's shutdown causes a double panic. `reentry_context_id` from #759 identifies execution permit re-entry. In a `no_std` binary, the application defines the global `#[panic_handler]`. On stable Rust `no_std`, if the application or runtime does not provide panic catching, calling the boundary hook or starting system termination when a delivery panic escapes cannot be guaranteed. #737 records this remaining difference as an environment difference. [Pekko difference record](../pekko-differences/737-no-std-fatal-panic.yaml) · [Rust `catch_unwind`](https://doc.rust-lang.org/std/panic/fn.catch_unwind.html) · [Rust Reference on panic](https://doc.rust-lang.org/reference/panic.html#unwinding)

## Model and replay

`fatal_delivery_contexts.qnt` records boundary hook invocations, termination callback counts, and termination completion at the moment a panic is received. Nested drives also observe the inner point where the panic is caught. In the termination-hook-wait scenario, a message that produces the hook completion notice sits behind the failing delivery. A test boundary whose `on` hook returns lets both `on` and `off` shutdown paths be compared.

Ran Quint 0.35.0 `quint run` with seed `0x737`. Across five `std` scenarios under both `on` and `off`, the fixed `step` satisfied `immediate` in all 10 cases while the previous `oldStep` violated it in all 10. Both `no_std` `on` and `off` cases also violated `immediate` (modeling an unwinding `no_std` configuration). All 12 `quint test` runs passed. Regenerate and check `std` traces with:

```sh
python3 scripts/fatal_delivery_traces.py --check
```

Rust's `fatal_delivery_replay_test` replays both traces through public driving APIs, confirming the implementation diverges from the old observations and matches the fixed ones. Because this work happened while local Rust builds were paused, Rust RED and GREEN runs were not executed locally.
