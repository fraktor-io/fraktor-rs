import HeavyQueueGuard
/-
Proofs about `LoggerInitVerdict::{decide, should_start, should_warn}`
(`crates/fraktor-actor-kernel-domain/src/event/logger_init_verdict.rs`, #1925), against the
Spec translated from `crates/fraktor-actor/specs/event_stream_subscriptions.qnt`:

| `event_stream_subscriptions.qnt` | theorem                            |
|----------------------------------|------------------------------------|
| `startLoggers` / `startFailing`  | `decide_refines`                   |
| `onlyAnsweringLoggersStart`      | `only_answering_loggers_start`     |
| `onlyAnsweringLoggersStart`      | `only_timed_out_warns`             |
| `onlyAnsweringLoggersStart`      | `start_and_warn_mutually_exclusive`|
-/
import RestartHistory.Funs
import LoggerInit.Spec

namespace LoggerInit.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

abbrev RustReply := event.logger_init_reply.LoggerInitReply
abbrev RustVerdict := event.logger_init_verdict.LoggerInitVerdict

/-- Abstraction from the Rust `LoggerInitReply` to `LoggerInit.Spec.Reply`. -/
def absReply : RustReply → LoggerInit.Spec.Reply
  | .LoggerInitialized => .loggerInitialized
  | .Unexpected => .unexpected
  | .TimedOut => .timedOut
  | .AskFailed => .askFailed

/-- Abstraction from the Rust `LoggerInitVerdict` to `LoggerInit.Spec.Outcome`. -/
def absVerdict : RustVerdict → LoggerInit.Spec.Outcome
  | .Start => { started := true, warned := false }
  | .FailWithWarning => { started := false, warned := true }
  | .FailUnexpected => { started := false, warned := false }
  | .FailAsk => { started := false, warned := false }

/- Informal: case split on all four `LoggerInitReply` variants; each variant maps
directly to the corresponding `LoggerInitVerdict` whose abstraction equals
`Spec.decide (absReply reply)`. -/
theorem decide_refines (reply : RustReply) :
    ∃ v, event.logger_init_verdict.LoggerInitVerdict.decide reply = ok v ∧
      absVerdict v = LoggerInit.Spec.decide (absReply reply) := by
  cases reply <;> exact ⟨_, rfl, rfl⟩

/- Informal: case split on `reply`; `should_start` returns `ok true` iff `reply` is
`LoggerInitialized`. -/
theorem only_answering_loggers_start (reply : RustReply) :
    ∃ v started,
      event.logger_init_verdict.LoggerInitVerdict.decide reply = ok v ∧
      event.logger_init_verdict.LoggerInitVerdict.should_start v = ok started ∧
      (started = true ↔ reply = .LoggerInitialized) := by
  cases reply <;> exact ⟨_, _, rfl, rfl, by simp⟩

/- Informal: case split on `reply`; `should_warn` returns `ok true` iff `reply` is
`TimedOut`. -/
theorem only_timed_out_warns (reply : RustReply) :
    ∃ v warned,
      event.logger_init_verdict.LoggerInitVerdict.decide reply = ok v ∧
      event.logger_init_verdict.LoggerInitVerdict.should_warn v = ok warned ∧
      (warned = true ↔ reply = .TimedOut) := by
  cases reply <;> exact ⟨_, _, rfl, rfl, by simp⟩

/- Informal: case split on `reply`; no verdict has both `should_start = true` and
`should_warn = true`. -/
theorem start_and_warn_mutually_exclusive (reply : RustReply) :
    ∃ v started warned,
      event.logger_init_verdict.LoggerInitVerdict.decide reply = ok v ∧
      event.logger_init_verdict.LoggerInitVerdict.should_start v = ok started ∧
      event.logger_init_verdict.LoggerInitVerdict.should_warn v = ok warned ∧
      ¬ (started = true ∧ warned = true) := by
  cases reply <;> exact ⟨_, _, _, rfl, rfl, rfl, by simp⟩

/- Informal: combine `decide_refines` with case analysis on `reply` to prove
`Spec.OnlyAnsweringLoggersStart` directly for the Rust `decide` function. -/
theorem decide_satisfies_spec (reply : RustReply) :
    ∃ v, event.logger_init_verdict.LoggerInitVerdict.decide reply = ok v ∧
      LoggerInit.Spec.OnlyAnsweringLoggersStart (absReply reply) (absVerdict v) := by
  cases reply <;> exact ⟨_, rfl, by simp [LoggerInit.Spec.OnlyAnsweringLoggersStart, absReply, absVerdict]⟩

end LoggerInit.Proofs
