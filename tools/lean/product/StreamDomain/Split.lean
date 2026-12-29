import StreamDomain.Funs

/-
Who decides about a failed predicate of `splitWhen` and `splitAfter`, and what becomes of an opened substream,
proved for every directive and every state of `out`.

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `failure_without_a_substream_ends_the_stage` | `crates/stream/kernel/specs/interface/split_handover_contract.qnt` | `opened` (`Throws`), `failureWithoutASubstreamEndsTheStage` |
| `only_resume_drops_an_element` | `crates/stream/kernel/specs/interface/split_handover_contract.qnt` | `continued` (`Throws`), `onlyResumeDropsAnElement` |
| `handover_completes_iff_out_is_closed` | `crates/stream/kernel/specs/interface/split_handover_contract.qnt` | `handedOver` (`receiver != Receiving`), `theStageEndsAsOne` |
| `handover_waits_iff_nobody_asked` | `crates/stream/kernel/specs/interface/split_handover_contract.qnt` | `handedOver` (`waits`) |
| `handover_pushes_only_what_was_asked_for` | `crates/stream/kernel/specs/interface/split_handover_contract.qnt` | `handedOver` (`pushed`), `everySubstreamWasAskedFor` |
| `handover_behind_a_single_never_asks_for_an_element` | `crates/stream/kernel/specs/interface/split_handover_contract.qnt` | `opened` (`Splits`), `aSingleHasASubstreamBehindIt` |
-/

namespace StreamDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev SplitDirective := supervision.supervision_directive.SupervisionDirective

/- Informal: the predicate runs outside any `try` while no substream is open (`StreamOfStreams.scala:642-655`),
so there is no directive, and the failure ends the stage. -/
theorem failure_without_a_substream_ends_the_stage :
    substream.split_failure.SplitFailure.decide none = ok .FailStage := by
  simp [substream.split_failure.SplitFailure.decide]

/- Informal: the element is dropped exactly when a substream was open and its strategy said `Resume`
(`StreamOfStreams.scala:746-755`). `Stop`, `Restart` and a failure without a substream all fail the stage. -/
theorem only_resume_drops_an_element (directive : Option SplitDirective) :
    substream.split_failure.SplitFailure.decide directive = ok .DropElement ↔ directive = some .Resume := by
  unfold substream.split_failure.SplitFailure.decide
  rcases directive with _ | directive
  · simp
  · cases directive <;> simp

/- Informal: `if (isClosed(out)) completeStage()` stands first (`StreamOfStreams.scala:664`), so neither demand
nor an element counts any more. -/
theorem handover_completes_iff_out_is_closed (closed available first : Bool) :
    substream.split_handover.SplitHandover.decide closed available first = ok .CompleteStage ↔ closed = true := by
  unfold substream.split_handover.SplitHandover.decide
  cases closed <;> cases available <;> cases first <;> simp

/- Informal: an open `out` without demand leaves the substream to the next `onPull`
(`StreamOfStreams.scala:630-635,671-675`). -/
theorem handover_waits_iff_nobody_asked (closed available first : Bool) :
    substream.split_handover.SplitHandover.decide closed available first = ok .WaitForDemand ↔
      closed = false ∧ available = false := by
  unfold substream.split_handover.SplitHandover.decide
  cases closed <;> cases available <;> cases first <;> simp

/- Informal: a push needs an open `out` with demand (`GraphStage.scala:883-890`). It happens for exactly the
substreams that hold their first element (`StreamOfStreams.scala:672-673`). -/
theorem handover_pushes_only_what_was_asked_for (closed available first : Bool) :
    substream.split_handover.SplitHandover.decide closed available first = ok .PushSubstream ↔
      closed = false ∧ available = true ∧ first = true := by
  unfold substream.split_handover.SplitHandover.decide
  cases closed <;> cases available <;> cases first <;> simp

/- Informal: `push(out, Source.single(elem))` takes the demand of `out` (`StreamOfStreams.scala:647-654`). The
empty substream behind it therefore waits for the next pull or ends with `out`. It never pulls `in` first,
which would hold it back until one more element arrives. -/
theorem handover_behind_a_single_never_asks_for_an_element (closed first : Bool) :
    substream.split_handover.SplitHandover.decide closed false first =
      ok (if closed then .CompleteStage else .WaitForDemand) := by
  unfold substream.split_handover.SplitHandover.decide
  cases closed <;> simp

end StreamDomain.Proofs
