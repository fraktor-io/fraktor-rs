import StreamDomain.Funs

/-
What the interpreter does about a panic in the code of a stage, stated from Apache Pekko v2.0.0 and proved over
every moment, with and without a running stage, with and without a silent stop.

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `panic_without_a_stage_is_rethrown` | `crates/stream/kernel/specs/impl/graph_interpreter_hoisted_catch_impl.qnt` | none, `GraphInterpreter.scala:455` |
| `panic_in_pre_start_or_post_stop_is_logged` | `crates/stream/kernel/specs/impl/graph_interpreter_hoisted_catch_impl.qnt` | `contract::isLogged`, `contract::contractHolds` |
| `panic_in_async_callback_is_silent` | `crates/stream/kernel/specs/impl/graph_interpreter_hoisted_catch_impl.qnt` | none, `GraphInterpreter.scala:597-604` |
| `panic_in_port_event_is_silent_iff_allowed` | `crates/stream/kernel/specs/impl/graph_interpreter_hoisted_catch_impl.qnt` | `contract::isLogged`, `contract::contractHolds` |
| `only_a_port_event_reads_the_silent_stop` | `crates/stream/kernel/specs/impl/graph_interpreter_hoisted_catch_impl.qnt` | `contract::isLogged`, `contract::contractHolds` |
-/

namespace StreamDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_kernel_domain

/-- The answer of the interpreter to a panic. -/
def panicVerdict (moment : interpreter.stage_panic_moment.StagePanicMoment) (active silent : Bool) :
    Result interpreter.stage_panic_verdict.StagePanicVerdict := do
  let decision ← interpreter.stage_panic_decision.StagePanicDecision.classify moment active silent
  ok (interpreter.stage_panic_decision.StagePanicDecision.verdict decision)

/- Informal: `if (activeStage eq null) throw e` (`GraphInterpreter.scala:455`). A panic that no stage ran for
goes on, and only such a panic does. -/
theorem panic_without_a_stage_is_rethrown
    (moment : interpreter.stage_panic_moment.StagePanicMoment) (active silent : Bool) :
    panicVerdict moment active silent = ok .ReThrow ↔ active = false := by
  unfold panicVerdict interpreter.stage_panic_decision.StagePanicDecision.classify
    interpreter.stage_panic_decision.StagePanicDecision.verdict
  cases moment <;> cases active <;> cases silent <;> simp

/- Informal: an error of `preStart` and one of `postStop` is always logged (`GraphInterpreter.scala:369`, `866`),
whatever the supervision of the stage is. -/
theorem panic_in_pre_start_or_post_stop_is_logged (silent : Bool) :
    panicVerdict .PreStart true silent = ok .LogAndFail ∧
      panicVerdict .PostStop true silent = ok .LogAndFail := by
  unfold panicVerdict interpreter.stage_panic_decision.StagePanicDecision.classify
    interpreter.stage_panic_decision.StagePanicDecision.verdict
  cases silent <;> simp

/- Informal: `runAsyncInput` calls `failStage(ex)` and logs nothing (`GraphInterpreter.scala:597-604`). -/
theorem panic_in_async_callback_is_silent (silent : Bool) :
    panicVerdict .AsyncCallback true silent = ok .FailSilently := by
  unfold panicVerdict interpreter.stage_panic_decision.StagePanicDecision.classify
    interpreter.stage_panic_decision.StagePanicDecision.verdict
  cases silent <;> simp

/- Informal: `reportStageError` logs what escapes a port event (`GraphInterpreter.scala:454-471`), and a supervised
function under `Supervision.Stop` fails its stage before that, without a log (`Ops.scala:73-81`). -/
theorem panic_in_port_event_is_silent_iff_allowed (silent : Bool) :
    (panicVerdict .PortEvent true silent = ok .FailSilently ↔ silent = true) ∧
      (panicVerdict .PortEvent true silent = ok .LogAndFail ↔ silent = false) := by
  unfold panicVerdict interpreter.stage_panic_decision.StagePanicDecision.classify
    interpreter.stage_panic_decision.StagePanicDecision.verdict
  cases silent <;> simp

/- Informal: the supervision of a stage changes the answer to a panic of a port event only
(`Ops.scala:73-81` is inside `onPush`). -/
theorem only_a_port_event_reads_the_silent_stop
    (moment : interpreter.stage_panic_moment.StagePanicMoment) (active : Bool)
    (h : panicVerdict moment active true ≠ panicVerdict moment active false) :
    moment = .PortEvent ∧ active = true := by
  unfold panicVerdict interpreter.stage_panic_decision.StagePanicDecision.classify
    interpreter.stage_panic_decision.StagePanicDecision.verdict at h
  cases moment <;> cases active <;> simp_all

end StreamDomain.Proofs
