import HeavyQueueGuard
import TypedBehaviorStep.Generated
import TypedBehaviorStep.Spec

/-! Proofs of the step a typed actor takes with the behavior an input returned
(`crates/fraktor-actor-typed-domain/src/behavior/next_behavior_step.rs` and
`canonical_step.rs`, Issue #2321), against `TypedBehaviorStep.Spec` (Pekko v2.0.0
`ActorAdapter.next` and `Behavior.canonicalize`) and
`crates/fraktor-actor-typed/specs/typed_actor_adapter_receive.qnt`:

| Theorem | Quint invariant / action |
|---|---|
| `next_step_refines_spec` | `nextStep`, `handle` |
| `canonical_step_refines_spec` | `canonicalStep`, `handle` |
| `same_keeps_current` | `messageSame`, `sameAndUnhandledKeepBehavior` |
| `unhandled_keeps_current` | `messageUnhandled`, `sameAndUnhandledKeepBehavior` |
| `keeps_current_iff_same_or_unhandled` | `keepsCurrent`, `sameAndUnhandledKeepBehavior` |
| `replace_iff_live_behavior` | `messageReplace`, `sameAndUnhandledKeepBehavior` |
| `next_agrees_with_canonicalize` | `nextStepAgreesWithCanonicalize`, `messageDeferred` |
| `stopped_stops` | `nextStepAgreesWithCanonicalize` (`stopped`) |
| `failed_fails` | `nextStepAgreesWithCanonicalize` (`failed`) |
-/

namespace TypedBehaviorStep.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_typed_domain
open behavior.behavior_tag behavior.canonical_step behavior.next_behavior_step

theorem next_step_refines_spec (tag : BehaviorTag) :
    NextBehaviorStep.of tag = ok (TypedBehaviorStep.Spec.nextStep tag) := by
  cases tag <;> rfl

theorem canonical_step_refines_spec (tag : BehaviorTag) :
    CanonicalStep.of tag = ok (TypedBehaviorStep.Spec.canonicalStep tag) := by
  cases tag <;> rfl

theorem same_keeps_current : NextBehaviorStep.of .Same = ok .KeepCurrent := by
  rfl

theorem unhandled_keeps_current : NextBehaviorStep.of .Unhandled = ok .Unhandled := by
  rfl

/-- The actor keeps its current behavior exactly when the input returned `same` or `unhandled`:
no other behavior leaves it in place, and those two never replace or rebuild it. -/
theorem keeps_current_iff_same_or_unhandled (tag : BehaviorTag) :
    TypedBehaviorStep.Spec.keepsCurrent (TypedBehaviorStep.Spec.nextStep tag) = true ↔
      (tag = .Same ∨ tag = .Unhandled) := by
  cases tag <;> simp [TypedBehaviorStep.Spec.keepsCurrent, TypedBehaviorStep.Spec.nextStep,
    TypedBehaviorStep.Spec.canonicalStep]

theorem replace_iff_live_behavior (tag : BehaviorTag) :
    NextBehaviorStep.of tag = ok .Replace ↔
      (tag = .Extensible ∨ tag = .Intercepted ∨ tag = .Empty ∨ tag = .Ignore) := by
  cases tag <;> simp [NextBehaviorStep.of]

/-- Every step the actor takes for a behavior that `next` hands to `canonicalize` is what
`canonicalize` does with it: keeping the current behavior is `ReturnCurrent`, building a
deferred one is `Expand`, and replacing is `ReturnSelf`. -/
theorem next_agrees_with_canonicalize (tag : BehaviorTag) :
    (NextBehaviorStep.of tag = ok .KeepCurrent → CanonicalStep.of tag = ok .ReturnCurrent) ∧
    (NextBehaviorStep.of tag = ok .Unhandled → CanonicalStep.of tag = ok .ReturnCurrent) ∧
    (NextBehaviorStep.of tag = ok .Resolve → CanonicalStep.of tag = ok .Expand) ∧
    (NextBehaviorStep.of tag = ok .Replace → CanonicalStep.of tag = ok .ReturnSelf) := by
  cases tag <;> simp [NextBehaviorStep.of, CanonicalStep.of]

theorem stopped_stops : NextBehaviorStep.of .Stopped = ok .Stop := by
  rfl

theorem failed_fails : NextBehaviorStep.of .Failed = ok .Fail := by
  rfl

end TypedBehaviorStep.Proofs
