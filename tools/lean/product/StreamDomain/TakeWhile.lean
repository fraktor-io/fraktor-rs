import StreamDomain.Funs

/-
Which elements `takeWhile` emits and how it ends, proved for every type of element, every predicate that may
fail, every directive and every sequence of elements, both with and without `inclusive`.

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `emitted_iff_accepted_or_inclusive` | `crates/stream/kernel/specs/interface/take_while_contract.qnt` | `judged`, `refused` (`if (s.inclusive) emitted(s, element)`) |
| `completes_iff_refused` | `crates/stream/kernel/specs/interface/take_while_contract.qnt` | `judged`, `firstRefusalEndsTheStream` |
| `only_stop_fails` | `crates/stream/kernel/specs/interface/take_while_contract.qnt` | `failed`, `onlyStopFails` |
| `run_is_the_accepted_prefix` | `crates/stream/kernel/specs/interface/take_while_contract.qnt` | `onlyAcceptedElementsPass`, `firstRefusalEndsTheStream`, `onlyStopFails` |
| `without_failures_the_directive_is_not_read` | `crates/stream/kernel/specs/interface/take_while_contract.qnt` | `judged` |
-/

namespace StreamDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev TakeWhileStep := lifecycle.take_while_step.TakeWhileStep
abbrev TakeWhileDirective := supervision.supervision_directive.SupervisionDirective

/-- The steps in which the stage pushes the element. -/
def TakeWhilePushes : TakeWhileStep → Prop
  | .Emit | .EmitAndComplete => True
  | .Complete => False

/-- The steps in which the stage calls `completeStage`. -/
def TakeWhileCompletes : TakeWhileStep → Prop
  | .Emit => False
  | .EmitAndComplete | .Complete => True

/- Informal: `push(out, elem)` runs when the predicate holds (`Ops.scala:163-164`), and when it does not hold
only if `inclusive` (line 166). -/
theorem emitted_iff_accepted_or_inclusive (holds inclusive : Bool) :
    ∃ step, lifecycle.take_while_step.TakeWhileStep.of holds inclusive = ok step ∧
      (TakeWhilePushes step ↔ (holds = true ∨ inclusive = true)) := by
  cases holds <;> cases inclusive <;>
    simp [lifecycle.take_while_step.TakeWhileStep.of, TakeWhilePushes]

/- Informal: `completeStage()` runs for a refused element and for no other, whether or not it was pushed
(`Ops.scala:165-168`). -/
theorem completes_iff_refused (holds inclusive : Bool) :
    ∃ step, lifecycle.take_while_step.TakeWhileStep.of holds inclusive = ok step ∧
      (TakeWhileCompletes step ↔ holds = false) := by
  cases holds <;> cases inclusive <;>
    simp [lifecycle.take_while_step.TakeWhileStep.of, TakeWhileCompletes]

inductive TakeWhileEnding where
  | open
  | completed
  | failed
  deriving DecidableEq

/-- What the receiver has got, and how the stream has ended. -/
structure TakeWhileRun (T : Type) where
  emitted : List T
  ending : TakeWhileEnding

/-- What the stage does when the predicate failed: it fails for the outcome `FailStage` and asks for the next
element for the two others. -/
def takeWhileFailure {T : Type} (directive : TakeWhileDirective) (run : TakeWhileRun T) :
    Result (TakeWhileRun T) := do
  let outcome ← supervision.supervision_outcome.SupervisionOutcome.resolve directive
  match outcome with
  | .FailStage => ok { run with ending := .failed }
  | .DropAndPull => ok run
  | .ResetAndPull => ok run

/- Informal: `Supervision.Stop => failStage(ex)`, and `pull(in)` for every other directive
(`Ops.scala:169-174`). -/
theorem only_stop_fails {T : Type} (directive : TakeWhileDirective) (run : TakeWhileRun T) :
    takeWhileFailure directive run =
      ok (match directive with
        | .Stop => { run with ending := .failed }
        | _ => run) := by
  cases directive <;> simp [takeWhileFailure, supervision.supervision_outcome.SupervisionOutcome.resolve]

/-- One push of `takeWhile`. `predicate element` is `none` when the predicate fails. A stage that has ended gets
no element. -/
def takeWhilePushed {T : Type} (predicate : T → Option Bool) (directive : TakeWhileDirective)
    (inclusive : Bool) (run : TakeWhileRun T) (element : T) : Result (TakeWhileRun T) := do
  match run.ending with
  | .open =>
    match predicate element with
    | none => takeWhileFailure directive run
    | some holds =>
      let step ← lifecycle.take_while_step.TakeWhileStep.of holds inclusive
      match step with
      | .Emit => ok { run with emitted := run.emitted ++ [element] }
      | .EmitAndComplete => ok { emitted := run.emitted ++ [element], ending := .completed }
      | .Complete => ok { run with ending := .completed }
  | _ => ok run

/-- What `takeWhile` makes of `elements`, told without the stage: a directive other than `Stop` leaves out the
elements for which the predicate fails. Of the rest, the longest accepted prefix passes, and the element behind
it says how the stream ends. -/
def takeWhileResult {T : Type} (predicate : T → Option Bool) (directive : TakeWhileDirective)
    (inclusive : Bool) (elements : List T) : TakeWhileRun T :=
  let judged := match directive with
    | .Stop => elements
    | _ => elements.filter (fun element => (predicate element).isSome)
  let accepted := judged.takeWhile (fun element => predicate element = some true)
  match judged.dropWhile (fun element => predicate element = some true) with
  | [] => { emitted := accepted, ending := .open }
  | last :: _ =>
    if (predicate last).isNone then { emitted := accepted, ending := .failed }
    else { emitted := if inclusive then accepted ++ [last] else accepted, ending := .completed }

theorem take_while_ended_stays {T : Type} (predicate : T → Option Bool) (directive : TakeWhileDirective)
    (inclusive : Bool) (elements : List T) (run : TakeWhileRun T) (h : run.ending ≠ .open) :
    elements.foldlM (takeWhilePushed predicate directive inclusive) run = ok run := by
  induction elements with
  | nil => rfl
  | cons element rest ih =>
    have step : takeWhilePushed predicate directive inclusive run element = ok run := by
      unfold takeWhilePushed
      cases he : run.ending <;> simp_all
    rw [List.foldlM_cons, step, bind_tc_ok, ih]

/- Informal: by induction over the elements. An accepted element is pushed and the stage goes on, a refused one
ends it (`Ops.scala:163-168`), and a failure ends it under `Stop` only (lines 169-174). No push fails. -/
theorem run_is_the_accepted_prefix {T : Type} (predicate : T → Option Bool) (directive : TakeWhileDirective)
    (inclusive : Bool) (elements before : List T) :
    elements.foldlM (takeWhilePushed predicate directive inclusive) { emitted := before, ending := .open } =
      ok { emitted := before ++ (takeWhileResult predicate directive inclusive elements).emitted,
           ending := (takeWhileResult predicate directive inclusive elements).ending } := by
  induction elements generalizing before with
  | nil => cases directive <;> simp [takeWhileResult] <;> rfl
  | cons element rest ih =>
    rw [List.foldlM_cons]
    cases hp : predicate element with
    | none =>
      cases directive with
      | Stop =>
        have step : takeWhilePushed predicate .Stop inclusive { emitted := before, ending := .open } element =
            ok { emitted := before, ending := .failed } := by
          simp [takeWhilePushed, hp, only_stop_fails]
        rw [step, bind_tc_ok, take_while_ended_stays _ _ _ _ _ (by simp)]
        simp [takeWhileResult, hp]
      | Resume =>
        have step : takeWhilePushed predicate .Resume inclusive { emitted := before, ending := .open } element =
            ok { emitted := before, ending := .open } := by
          simp [takeWhilePushed, hp, only_stop_fails]
        rw [step, bind_tc_ok, ih]
        simp [takeWhileResult, hp]
      | Restart =>
        have step : takeWhilePushed predicate .Restart inclusive { emitted := before, ending := .open } element =
            ok { emitted := before, ending := .open } := by
          simp [takeWhilePushed, hp, only_stop_fails]
        rw [step, bind_tc_ok, ih]
        simp [takeWhileResult, hp]
    | some holds =>
      cases holds with
      | true =>
        have step : takeWhilePushed predicate directive inclusive { emitted := before, ending := .open } element =
            ok { emitted := before ++ [element], ending := .open } := by
          simp [takeWhilePushed, hp, lifecycle.take_while_step.TakeWhileStep.of]
        rw [step, bind_tc_ok, ih]
        cases directive <;> simp [takeWhileResult, hp] <;> split <;> (try split) <;> (try split) <;> simp_all
      | false =>
        have step : takeWhilePushed predicate directive inclusive { emitted := before, ending := .open } element =
            ok { emitted := if inclusive then before ++ [element] else before, ending := .completed } := by
          cases inclusive <;> simp [takeWhilePushed, hp, lifecycle.take_while_step.TakeWhileStep.of]
        rw [step, bind_tc_ok, take_while_ended_stays _ _ _ _ _ (by simp)]
        cases directive <;> cases inclusive <;> simp [takeWhileResult, hp]

/- Informal: without a failure the `catch` of `Ops.scala:169-174` is not reached, so the emitted elements are
those of Scala's `takeWhile`, and the first refused one when `inclusive`, whatever the directive is. -/
theorem without_failures_the_directive_is_not_read {T : Type} (accepts : T → Bool)
    (directive : TakeWhileDirective) (inclusive : Bool) (elements : List T) :
    (takeWhileResult (fun element => some (accepts element)) directive inclusive elements).emitted =
      elements.takeWhile accepts ++
        (if inclusive then (elements.dropWhile accepts).take 1 else []) := by
  cases directive <;> cases inclusive <;> simp [takeWhileResult] <;> split <;> simp_all

end StreamDomain.Proofs
