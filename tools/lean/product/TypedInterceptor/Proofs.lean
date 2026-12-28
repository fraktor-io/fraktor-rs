import TypedInterceptor.Generated

/-! Proofs of pure typed interceptor routing, deduplication, and
`transform_messages` stacking decisions in
`crates/actor-typed/kernel/src/internal/behavior/interceptor_decision.rs`
(#1822, #1311).

Source of specification (Pekko v2.0.0 `InterceptorImpl.scala:90-130, 210-246`
and `crates/actor-typed/kernel/specs/interface/typed_behavior_interceptor_contract.qnt`):
* `decide_message_routing` (Quint `decideMessageRouting`, action `receiveMessage`,
  invariant `bypassNeverIntercepted`):
  - Returns `Intercept` iff `accepts_any = true` or `type_matches = true`.
  - Returns `Bypass` iff `accepts_any = false` and `type_matches = false`.
* `decide_deduplicate` (Quint `decideDeduplicate`, action `evaluateDeduplicate`,
  invariant `deduplicateDecisionComplete`):
  - Returns `WrapNested` iff the started behavior is alive, not `unhandled`,
    not `same`, and no duplicate interceptor exists in the stack.
  - Otherwise returns `ReturnUnwrapped`.
* `decide_transform_is_same` (Quint `decideTransformIsSame`, action `wrapWithTransform`,
  invariants `transformStackAtMostOne`, `conflictTerminates`):
  - Non-transform interceptors yield `NotTransform`.
  - Equal matcher IDs yield `SameTransform` (deduplicate).
  - Distinct matcher IDs yield `TransformConflict` (illegal state panic).
* `decide_transform_match` (Quint `decideTransformMatch`, action `receiveMessage`,
  invariant `unmatchedNeverDelivered`):
  - `true` yields `ForwardTransformed`; `false` yields `Unhandled`. -/

namespace TypedInterceptor.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_typed_kernel
open internal.behavior.interceptor_decision

/-! ### 1. `decide_message_routing` -/

theorem decide_message_routing_accepts_any_intercepts (type_matches : Bool) :
    InterceptorDecision.decide_message_routing true type_matches = ok .Intercept := by
  simp [InterceptorDecision.decide_message_routing]

theorem decide_message_routing_matching_type_intercepts (accepts_any : Bool) :
    InterceptorDecision.decide_message_routing accepts_any true = ok .Intercept := by
  cases accepts_any <;> simp [InterceptorDecision.decide_message_routing]

theorem decide_message_routing_mismatch_bypasses :
    InterceptorDecision.decide_message_routing false false = ok .Bypass := by
  simp [InterceptorDecision.decide_message_routing]

theorem decide_message_routing_complete (accepts_any type_matches : Bool) :
    InterceptorDecision.decide_message_routing accepts_any type_matches =
      if accepts_any || type_matches then ok .Intercept else ok .Bypass := by
  cases accepts_any <;> cases type_matches <;> simp [InterceptorDecision.decide_message_routing]

/-! ### 2. `decide_deduplicate` -/

theorem decide_deduplicate_unhandled_unwrapped
    (is_same is_alive duplicate_exists : Bool) :
    InterceptorDecision.decide_deduplicate true is_same is_alive duplicate_exists =
      ok .ReturnUnwrapped := by
  simp [InterceptorDecision.decide_deduplicate]

theorem decide_deduplicate_same_unwrapped
    (is_unhandled is_alive duplicate_exists : Bool) :
    InterceptorDecision.decide_deduplicate is_unhandled true is_alive duplicate_exists =
      ok .ReturnUnwrapped := by
  cases is_unhandled <;> simp [InterceptorDecision.decide_deduplicate]

theorem decide_deduplicate_dead_unwrapped
    (is_unhandled is_same duplicate_exists : Bool) :
    InterceptorDecision.decide_deduplicate is_unhandled is_same false duplicate_exists =
      ok .ReturnUnwrapped := by
  cases is_unhandled <;> cases is_same <;> simp [InterceptorDecision.decide_deduplicate]

theorem decide_deduplicate_duplicate_unwrapped
    (is_unhandled is_same is_alive : Bool) :
    InterceptorDecision.decide_deduplicate is_unhandled is_same is_alive true =
      ok .ReturnUnwrapped := by
  cases is_unhandled <;> cases is_same <;> cases is_alive <;> simp [InterceptorDecision.decide_deduplicate]

theorem decide_deduplicate_alive_fresh_wraps :
    InterceptorDecision.decide_deduplicate false false true false = ok .WrapNested := by
  simp [InterceptorDecision.decide_deduplicate]

theorem decide_deduplicate_complete
    (is_unhandled is_same is_alive duplicate_exists : Bool) :
    InterceptorDecision.decide_deduplicate is_unhandled is_same is_alive duplicate_exists =
      if !is_unhandled && !is_same && is_alive && !duplicate_exists then ok .WrapNested
      else ok .ReturnUnwrapped := by
  cases is_unhandled <;> cases is_same <;> cases is_alive <;> cases duplicate_exists <;>
    simp [InterceptorDecision.decide_deduplicate]

/-! ### 3. `decide_transform_is_same` -/

theorem decide_transform_is_same_non_transform
    (self_id other_id : Std.U64) :
    InterceptorDecision.decide_transform_is_same self_id false other_id = ok .NotTransform := by
  simp [InterceptorDecision.decide_transform_is_same]

theorem decide_transform_is_same_equal_ids (id : Std.U64) :
    InterceptorDecision.decide_transform_is_same id true id = ok .SameTransform := by
  simp [InterceptorDecision.decide_transform_is_same]

theorem decide_transform_is_same_distinct_ids
    (self_id other_id : Std.U64) (hNe : self_id ≠ other_id) :
    InterceptorDecision.decide_transform_is_same self_id true other_id = ok .TransformConflict := by
  simp [InterceptorDecision.decide_transform_is_same, hNe]

/-! ### 4. `decide_transform_match` -/

theorem decide_transform_match_true :
    InterceptorDecision.decide_transform_match true = ok .ForwardTransformed := by
  simp [InterceptorDecision.decide_transform_match]

theorem decide_transform_match_false :
    InterceptorDecision.decide_transform_match false = ok .Unhandled := by
  simp [InterceptorDecision.decide_transform_match]

end TypedInterceptor.Proofs
