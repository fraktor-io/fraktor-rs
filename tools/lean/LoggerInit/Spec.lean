import HeavyQueueGuard
/-
The logger-initialization verdict, translated from the Quint model
`crates/fraktor-actor/specs/event_stream_subscriptions.qnt` (#1925), which is checked by
Quint Verify and replayed against the Rust code by
`crates/fraktor-actor-kernel/src/kernel/event/event_stream_subscriptions_mbt_test.rs`.
The model names the lines of Pekko v2.0.0
`actor/src/main/scala/org/apache/pekko/event/Logging.scala` it follows (123-185, 216-243).

What is translated:

| `event_stream_subscriptions.qnt`           | here                          |
|--------------------------------------------|-------------------------------|
| `StartLoggers` / `StartSilentLogger` / `StartWrongLogger` | `Reply`        |
| `Start` (`Started` / `NotStarted`)         | `Outcome.started`             |
| `warned : bool`                            | `Outcome.warned`              |
| `onlyAnsweringLoggersStart`                | `OnlyAnsweringLoggersStart`   |
-/

namespace LoggerInit.Spec

/-- The classified reply to `InitializeLogger(bus)`. -/
inductive Reply where
  | loggerInitialized
  | unexpected
  | timedOut
  | askFailed
  deriving DecidableEq, Repr

/-- The observable start outcome and warning flag from `event_stream_subscriptions.qnt`. -/
structure Outcome where
  started : Bool
  warned : Bool
  deriving DecidableEq, Repr

/-- The specification of `LoggingBus.addLogger`'s verdict. -/
def decide (reply : Reply) : Outcome :=
  match reply with
  | .loggerInitialized => { started := true, warned := false }
  | .timedOut => { started := false, warned := true }
  | .unexpected => { started := false, warned := false }
  | .askFailed => { started := false, warned := false }

/-- `onlyAnsweringLoggersStart` from `event_stream_subscriptions.qnt`:
only a logger that answers `LoggerInitialized` starts, and only a timed-out
(silent) logger makes the stream publish the startup Warning. -/
def OnlyAnsweringLoggersStart (reply : Reply) (outcome : Outcome) : Prop :=
  (outcome.started = true ↔ reply = .loggerInitialized) ∧
  (outcome.warned = true ↔ reply = .timedOut)

end LoggerInit.Spec
