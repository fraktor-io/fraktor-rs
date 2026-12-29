# #1166 Stopping `TestProbe` with `PoisonPill`

English | [日本語](./issue-1166-test-probe-poison-pill.ja.md)

This document records the fix for [#1166](https://github.com/fraktor-io/fraktor-rs/issues/1166). Child D of #203 (cases 27 through 31 of `CoordinatedShutdownSpec`) watches `TestProbe.ref`, sends `PoisonPill`, and expects `Terminated`.

## Upstream and current behavior comparison

| Observation | Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`) | fraktor-rs `main` (`12e34ae9f0`) |
| --- | --- | --- |
| Probe ref | `TestProbe` extends `TestKit` and `ref` returns `testActor`. `testActor` is a normal `TestActor` on the calling-thread dispatcher created with `systemActorOf` (`TestKit.scala:117-150, 188-198, 1007-1046`) | `TestKitBase::new` creates a `/system/<name>` function ref with `WeakActorSystem::function_ref`. `TestKit` uses the same path |
| `PoisonPill` | `ActorCell.autoReceiveMessage` calls `self.stop()` (`ActorCell.scala:587-599`). It never reaches `TestActor.receive` | The function ref handler forwards it to `TestActor::receive` and enqueues it in the receive queue |
| Watch | Watchers of the stopped `TestActor` receive `Terminated` | Stopping the function ref via `WeakActorSystem::stop` makes the executor deliver `Terminated` to watchers, but `PoisonPill` has no path into this stop |

## Fix

Change only `spawn_function_ref` in `crates/actor-testkit/bundle/src/test_kit/test_kit_base.rs`. The handler does not pass `PoisonPill` to `TestActor`; instead it stops its own ref with `WeakActorSystem::stop`. Do not change the kernel's `function_ref`. Upstream `FunctionRef` also passes `PoisonPill` to its function, so the kernel behavior already matches upstream.

The handler looks up its own ref by path before stopping it. Holding the ref directly would create a reference cycle across ref, boundary, handler, and ref, preventing the probe from being freed.

## Verification

`crates/actor-testkit/bundle/specs/interface/test_probe_poison_pill_contract.qnt` is a minimal specification written solely from upstream behavior. `tests/test_probe_poison_pill_mbt_test.rs` replays its run using two real probes. The negative control mutates behavior to enqueue `PoisonPill` and leave the probe running (the pre-fix behavior), and the replay rejects it on the first `PoisonPill` step.

In the specification, `sendPoisonPillBugQueuesPill` captures the pre-fix behavior and is excluded from `step`. The run `bugPillIsAMessageTest` uses it to enqueue `PoisonPill` and demonstrates with `quint test` that `pillNeverQueued` and `stoppedByTheFirstPill` fail, breaking `invariant` (#1190).

## Remaining differences

- Since #1191, a probe receiving `PoisonPill` stops on the next system drive ([design for #1191](issue-1191-test-probe-poison-pill-from-another-thread.md)). While an `AutoPilot` execution is pending on another thread, watchers can still receive `Terminated` before earlier messages enter the receive queue. Upstream processes earlier messages before stopping.
- Upstream `TestActor` also handles `Kill` and `Identify` via auto-receive and flushes its receive queue to dead letters in `postStop` when stopping (`TestKit.scala:144-149`). That was out of scope for #1166 and restored in #1192 (`docs/design/issue-1192-test-actor-auto-receive.md`).
