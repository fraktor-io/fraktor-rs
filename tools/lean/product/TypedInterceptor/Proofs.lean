import TypedInterceptor.Generated

/-! Proofs of pure typed interceptor routing, deduplication, and
`transform_messages` stacking decisions in
`crates/actor-typed/domain/src/behavior/interceptor_decision.rs`
(#1822, #1311, #3844).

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
  - `true` yields `ForwardTransformed`; `false` yields `Unhandled`.

Section 5 states the four decisions as Pekko writes them, over what Pekko looks
at instead of over the arguments of the Rust functions. -/

namespace TypedInterceptor.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_typed_domain
open behavior.interceptor_decision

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

/-! ### 5. The decisions of `InterceptorImpl.scala` -/

/-- `interceptMessageClass` (`BehaviorInterceptor.scala:44`), as `isAssignableFrom`
answers for the class of one message. -/
inductive MessageClass where
  /-- `null`: no message passes `aroundReceive` (`BehaviorInterceptor.scala:167`). -/
  | null
  /-- The class of every message. -/
  | any
  /-- Any other class. -/
  | other (isAssignable : Bool)
  deriving DecidableEq

def isAssignableFrom : MessageClass → Bool
  | .null => false
  | .any => true
  | .other isAssignable => isAssignable

/-- `InterceptorImpl.receive` (`InterceptorImpl.scala:92-97`): whether the
message goes to `aroundReceive`. -/
def goesToAroundReceive (c : MessageClass) : Bool :=
  match c with
  | .null => false
  | c => isAssignableFrom c

/-- A message goes to `around_receive` exactly when Pekko sends it to
`aroundReceive`, for every message class. -/
theorem decide_message_routing_eq_pekko (c : MessageClass) :
    InterceptorDecision.decide_message_routing (decide (c = .any)) (isAssignableFrom c) =
      ok (if goesToAroundReceive c then .Intercept else .Bypass) := by
  cases c with
  | null => simp [InterceptorDecision.decide_message_routing, isAssignableFrom, goesToAroundReceive]
  | any => simp [InterceptorDecision.decide_message_routing, goesToAroundReceive, isAssignableFrom]
  | other m =>
    cases m <;>
      simp [InterceptorDecision.decide_message_routing, goesToAroundReceive, isAssignableFrom]

/-- The behavior that `Behavior.start` answered (`InterceptorImpl.scala:107`).
The interceptors of its stack are listed from the outside in, each as the
answer of `interceptor.isSame` (`:113-118`, `Behavior.scala:228-242`). -/
inductive Started where
  | unhandled
  | same
  | stopped
  | failed
  | other (stack : List Bool)
  deriving DecidableEq

/-- `Behavior.isAlive` (`Behavior.scala:258-259`). -/
def isAlive : Started → Bool
  | .stopped | .failed => false
  | _ => true

/-- `Behavior.existsInStack` (`Behavior.scala:228-242`). -/
def existsInStack : Started → Bool
  | .other stack => stack.any id
  | _ => false

/-- `InterceptorImpl.deduplicate` (`InterceptorImpl.scala:108-121`): whether the
interceptor wraps the started behavior again. -/
def wrapsAgain (s : Started) : Bool :=
  if s = .unhandled ∨ s = .same ∨ ¬ isAlive s then false
  else !existsInStack s

/-- `decide_deduplicate` wraps exactly the behaviors that Pekko wraps, for every
started behavior and every stack of interceptors. -/
theorem decide_deduplicate_eq_pekko (s : Started) :
    InterceptorDecision.decide_deduplicate (decide (s = .unhandled)) (decide (s = .same))
        (isAlive s) (existsInStack s) =
      ok (if wrapsAgain s then .WrapNested else .ReturnUnwrapped) := by
  cases s with
  | other stack =>
    cases h : stack.any id <;>
      simp [InterceptorDecision.decide_deduplicate, wrapsAgain, isAlive, existsInStack, h]
  | _ => simp [InterceptorDecision.decide_deduplicate, wrapsAgain, isAlive]

/-- An interceptor never stands twice in a stack: where one of the interceptors
is the same, the behavior stays as it is. -/
theorem wraps_again_only_without_a_same_interceptor (stack : List Bool) :
    wrapsAgain (.other stack) = true ↔ ∀ isSame ∈ stack, isSame = false := by
  simp [wrapsAgain, isAlive, existsInStack]

/-- The interceptor that `TransformMessagesInterceptor.isSame` compares with. -/
inductive OtherInterceptor where
  | transformMessages (matcher : Std.U64)
  | another

/-- `TransformMessagesInterceptor.isSame` (`InterceptorImpl.scala:226-236`);
`none` where it throws `IllegalStateException`. -/
def isSame (matcher : Std.U64) : OtherInterceptor → Option Bool
  | .transformMessages otherMatcher => if otherMatcher = matcher then some true else none
  | .another => some false

def toSameDecision : Option Bool → InterceptorDecision
  | some true => .SameTransform
  | some false => .NotTransform
  | none => .TransformConflict

/-- `decide_transform_is_same` answers and refuses as Pekko, for every pair of
matchers; the identity that comes with another kind of interceptor is not read. -/
theorem decide_transform_is_same_eq_pekko (matcher unread : Std.U64) (other : OtherInterceptor) :
    (match other with
      | .transformMessages otherMatcher =>
        InterceptorDecision.decide_transform_is_same matcher true otherMatcher
      | .another => InterceptorDecision.decide_transform_is_same matcher false unread) =
      ok (toSameDecision (isSame matcher other)) := by
  cases other with
  | another => simp [InterceptorDecision.decide_transform_is_same, isSame, toSameDecision]
  | transformMessages otherMatcher =>
    by_cases h : matcher = otherMatcher
    · simp [InterceptorDecision.decide_transform_is_same, isSame, toSameDecision, h]
    · have h' : ¬ otherMatcher = matcher := fun e => h e.symm
      simp [InterceptorDecision.decide_transform_is_same, isSame, toSameDecision, h, h']

/-- `TransformMessagesInterceptor.aroundReceive` (`InterceptorImpl.scala:238-243`):
the matcher is a partial function, and a message outside of its domain is
unhandled. The transformed message reaches the target. -/
theorem decide_transform_match_eq_pekko {O I : Type} (matcher : O → Option I) (msg : O) :
    InterceptorDecision.decide_transform_match (matcher msg).isSome =
      ok (match matcher msg with
        | none => .Unhandled
        | some _ => .ForwardTransformed) := by
  cases matcher msg <;> simp [InterceptorDecision.decide_transform_match]

end TypedInterceptor.Proofs
