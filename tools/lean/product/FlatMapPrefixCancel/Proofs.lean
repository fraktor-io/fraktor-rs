/-
The actions earlyDownstreamCancel and lateDownstreamCancel of
crates/stream/kernel/specs/interface/substream_prefix_tail_contract.qnt
over every prefix length, demand and policy.
Line numbers refer to stream/src/main/scala/org/apache/pekko/stream/impl/fusing/FlatMapPrefix.scala
of Apache Pekko v2.0.0.
-/
import FlatMapPrefixCancel.Funs

namespace FlatMapPrefixCancel.Proofs

open Aeneas Aeneas.Std Result
open fraktor_stream_kernel_domain.substream.flat_map_prefix_cancel
open fraktor_stream_kernel_domain.substream.flat_map_prefix_downstream_action
open fraktor_stream_kernel_domain.substream.nested_cancel_policy

abbrev Action := FlatMapPrefixDownstreamAction

/-- The answer to a downstream cancellation in the given state of the stage. -/
def answer (materialized : Bool) (left : Usize) (pulled : Bool) (policy : NestedCancelPolicy) :
    Result Action := do
  let c ← FlatMapPrefixCancel.new materialized left pulled
  c.on_downstream_finish policy

/-- The cancellation is kept for the nested flow. -/
def Defers (a : Action) : Prop :=
  a = .DeferAndPull ∨ a = .DeferAndAwaitInput ∨ a = .DeferAndMaterializeNow

/-- FlatMapPrefix.scala:113-129. The decision has no failure, whatever the state. -/
theorem always_answers (m : Bool) (left : Usize) (pulled : Bool) (policy : NestedCancelPolicy) :
    ∃ a, answer m left pulled policy = ok a := by
  cases m <;> cases policy <;> cases pulled <;> by_cases h : left = 0#usize <;>
    simp [answer, FlatMapPrefixCancel.new, FlatMapPrefixCancel.on_downstream_finish, h]

/-- FlatMapPrefix.scala:114-115. Only the nested output is cancelled once the flow runs, and the
policy no longer matters. -/
theorem after_materialization_always_cancels_sub_sink (m : Bool) (left : Usize) (pulled : Bool)
    (policy : NestedCancelPolicy) :
    answer m left pulled policy = ok .CancelSubSink ↔ m = true := by
  cases m <;> cases policy <;> cases pulled <;> by_cases h : left = 0#usize <;>
    simp [answer, FlatMapPrefixCancel.new, FlatMapPrefixCancel.on_downstream_finish, h]

/-- FlatMapPrefix.scala:125-128. The value fails exactly when no flow runs and the policy is eager. -/
theorem eager_before_mat_fails_promise_and_cancels (m : Bool) (left : Usize) (pulled : Bool)
    (policy : NestedCancelPolicy) :
    answer m left pulled policy = ok .FailNeverMaterializedAndCancel ↔
      m = false ∧ policy = .EagerCancellation := by
  cases m <;> cases policy <;> cases pulled <;> by_cases h : left = 0#usize <;>
    simp [answer, FlatMapPrefixCancel.new, FlatMapPrefixCancel.on_downstream_finish, h]

/-- FlatMapPrefix.scala:119-121. The flow runs at once exactly when a deferred cancellation finds no
element missing. -/
theorem propagate_before_mat_zero_left_materializes_now (m : Bool) (left : Usize) (pulled : Bool)
    (policy : NestedCancelPolicy) :
    answer m left pulled policy = ok .DeferAndMaterializeNow ↔
      m = false ∧ policy = .PropagateToNested ∧ left.val = 0 := by
  cases m <;> cases policy <;> cases pulled <;> by_cases h : left = 0#usize <;>
    simp_all [answer, FlatMapPrefixCancel.new, FlatMapPrefixCancel.on_downstream_finish,
      UScalar.eq_equiv]

/-- FlatMapPrefix.scala:122-123. A missing element is requested when nobody has asked for one. -/
theorem propagate_before_mat_nonzero_left_defers_and_pulls (m : Bool) (left : Usize) (pulled : Bool)
    (policy : NestedCancelPolicy) :
    answer m left pulled policy = ok .DeferAndPull ↔
      m = false ∧ policy = .PropagateToNested ∧ 0 < left.val ∧ pulled = false := by
  cases m <;> cases policy <;> cases pulled <;> by_cases h : left = 0#usize <;>
    simp_all [answer, FlatMapPrefixCancel.new, FlatMapPrefixCancel.on_downstream_finish,
      UScalar.eq_equiv, Nat.pos_iff_ne_zero]

/-- FlatMapPrefix.scala:122. An inlet that has been pulled is never pulled twice. -/
theorem propagate_before_mat_nonzero_left_awaits_pulled_input (m : Bool) (left : Usize)
    (pulled : Bool) (policy : NestedCancelPolicy) :
    answer m left pulled policy = ok .DeferAndAwaitInput ↔
      m = false ∧ policy = .PropagateToNested ∧ 0 < left.val ∧ pulled = true := by
  cases m <;> cases policy <;> cases pulled <;> by_cases h : left = 0#usize <;>
    simp_all [answer, FlatMapPrefixCancel.new, FlatMapPrefixCancel.on_downstream_finish,
      UScalar.eq_equiv, Nat.pos_iff_ne_zero]

/-- FlatMapPrefix.scala:117-118. The cause is kept exactly when the policy propagates it to a flow
that does not run yet. -/
theorem defers_iff_propagating_before_materialization (m : Bool) (left : Usize) (pulled : Bool)
    (policy : NestedCancelPolicy) :
    (∃ a, answer m left pulled policy = ok a ∧ Defers a) ↔
      m = false ∧ policy = .PropagateToNested := by
  cases m <;> cases policy <;> cases pulled <;> by_cases h : left = 0#usize <;>
    simp [answer, FlatMapPrefixCancel.new, FlatMapPrefixCancel.on_downstream_finish, Defers, h]

end FlatMapPrefixCancel.Proofs
