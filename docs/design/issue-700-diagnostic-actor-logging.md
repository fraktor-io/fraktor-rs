# #700 and #701: DiagnosticActorLogging and MDC value types

English | [日本語](./issue-700-diagnostic-actor-logging.ja.md)

Restore the two temporary divergence rows (#700 and #701) in the differences list to match upstream Pekko v2.0.0. After restoring them, recount Ticket 3671 in `LoggerSpec` as ported and close both rows. [Issue #700](https://github.com/fraktor-io/fraktor-rs/issues/700) · [Issue #701](https://github.com/fraktor-io/fraktor-rs/issues/701)

## Upstream behavior

`DiagnosticActorLogging` (`actor/src/main/scala/org/apache/pekko/actor/Actor.scala:372-384`) is defined as follows:

```scala
trait DiagnosticActorLogging extends Actor {
  val log = pekko.event.Logging(this)
  def mdc(currentMessage: Any): MDC = emptyMDC
  override protected[pekko] def aroundReceive(receive: Actor.Receive, msg: Any): Unit =
    try {
      log.mdc(mdc(msg))
      super.aroundReceive(receive, msg)
    } finally {
      log.clearMDC()
    }
}
```

This definition establishes four contracts:

1. On every message receipt, populate the actor's logger with the result of `mdc(msg)` before running the behavior.
2. Clear the MDC when leaving the behavior, both on normal return and on exception (`finally`). Also clear it if `mdc(msg)` throws.
3. Wrap the `receive` passed to `aroundReceive`, which is the top of the behavior stack. Behaviors pushed with `context.become` also receive MDC.
4. Wrap message receipt only. `preStart`, `postStop`, and `preRestart` are not wrapped, so logs emitted there carry an empty MDC.

`MDC` has type `Map[String, Any]` (`event/Logging.scala:1176`), where values can be any type. Ticket 3671 in `LoggerSpec` (`LoggerSpec.scala:241-281`) asserts `w.mdc("requestId") == 1` and `w.mdc("currentMsgLength") == 22` as integers. On the consumer side, `Slf4jLogger.withMdc` (`slf4j/.../Slf4jLogger.scala:135-140`) converts each value with `String.valueOf(v)` before passing it to SLF4J MDC.

## Design for #700 (additive only)

### Public API

- `kernel::actor::DiagnosticActorLogging` (a trait with `Actor` as its supertrait).
  - `fn log(&mut self) -> &mut LogPublisher` corresponds to upstream `val log`.
  - `fn mdc(&mut self, current_message: &Message) -> Mdc` corresponds to upstream `mdc(currentMessage)`. Defaults to `empty_mdc()`.
- `Props::diagnostic(factory)` takes a factory that receives the actor's logger and returns the actor. Upstream activates this automatically via `Props[A]` when a class mixes in the trait. Rust has no mixin override, so the caller marks the actor as `DiagnosticActorLogging` at `Props` construction time through the type.

Do not add a public `around_receive`. Upstream `aroundReceive` is `protected[pekko]` and is not a user override point.

### Mechanism

- Add two internal hooks to `Actor` that take an unnameable token (`DeliveryToken`): `enter_delivery` and `leave_delivery`. Both default to no-ops. This follows the precedent of `BeforeInstallToken` on `initialize_before_install`. Existing `Actor` implementations do not change.
- `Props::diagnostic` builds a crate-internal wrapper (`DiagnosticActorAdapter<A>`). It forwards every `Actor` method to the inner `A` and overrides only the two hooks. `enter_delivery` writes `A::mdc(msg)` into `A::log()`, and `leave_delivery` clears it.
- `ActorContext::run_behavior` calls `enter_delivery` before popping the top of the behavior stack. Both stacked behavior frames and the initial `receive` run afterward (contract 3).
- `ActorCell::receive` calls `leave_delivery` after returning from the failure catcher. It runs on normal return and when the behavior or `mdc` panics and the catcher stops it (contract 2). No `unsafe` code is used.
- Lifecycle hooks (`pre_start`, `post_stop`, `pre_restart`, and `post_restart`) are not wrapped (contract 4).

### Log source and log class

Upstream `Logging(this)` (`event/Logging.scala:655-659`) sets the log source to `self.path.toString` (`LogSource.fromActor`, `:334-337`) and the log class to `getClass` (`:293`).

- **Log source.** Before `pre_start` (or inside `initialize_before_install` on recreate), the wrapper reads the actor's path from the context and binds the logger to the system's event stream. This matches upstream. The logger passed to the factory has no destination until that point.
- **Log class.** In fraktor, log class is an `i32` and cannot hold the actor's type. Use `3` (`ACTOR_LOG_CLASS`), which the executor attaches to actor-emitted events. This divergence is tracked separately in #703 and an open row in the differences list.

## #701

#701 changes an existing public signature and awaits owner decision. Its design is split into `docs/design/issue-701-mdc-value.md`. Do not modify production code until that decision is made. Because Ticket 3671 currently compares string values where upstream compares integers, do not count it until #701 is restored.

## Verification

- Wrote the RED tests first (commit `a5bb65935`). They fail to compile because `DiagnosticActorLogging` does not exist yet.
  - Updated Ticket 3671 in `logger_spec.rs` to remove manual test-side set/clear calls and construct the actor with `Props::diagnostic`.
  - Added four supporting tests in `diagnostic_actor_logging_test.rs` verifying that the log source is the actor's path, that `mdc` runs for pushed behaviors, that logs outside receive (`post_stop`) carry an empty MDC, and that logs after a panicking receive carry an empty MDC.
- Negative controls verified that each mutation breaks the expected tests:
  - Skipping `leave_delivery` fails the `post_stop` and panic tests.
  - Clearing MDC only on normal return fails the panic test.
  - Skipping `enter_delivery` for behavior frames fails the push test.
  - Not populating `mdc` fails three supporting tests and Ticket 3671.
  - Not setting the log source to the actor path fails the log source test.
- Run all gates (`scripts/check_pr.sh`).
