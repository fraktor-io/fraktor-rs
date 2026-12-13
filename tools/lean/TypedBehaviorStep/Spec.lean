import HeavyQueueGuard
import TypedBehaviorStep.Generated
/-
Specification of how a typed actor moves on to the behavior an input returned
(`crates/fraktor-actor-typed-domain/src/behavior/`, Issue #2321), translated from the pure
definitions of `crates/fraktor-actor-typed/specs/typed_actor_adapter_receive.qnt`, which
Quint Verify checks with the invariant `nextStepAgreesWithCanonicalize`:
- `canonicalStep` (the `.qnt` `canonicalStep`): `same` and `unhandled` return the current
  behavior, `deferred` expands, and any other kind returns itself.
- `nextStep` (the `.qnt` `nextStep`): `unhandled` reports the input unhandled, `failed`
  fails the actor, `stopped` stops it, and any other kind follows `canonicalStep`
  (`returnCurrent` keeps the current behavior, `expand` resolves, `returnSelf` replaces).
- `keepsCurrent` (the `.qnt` `keepsCurrent`): the steps that keep the current behavior.
The `.qnt` names a kind by its lower-case string; here the kinds are the Rust `BehaviorTag`.
-/

namespace TypedBehaviorStep.Spec

open fraktor_actor_typed_domain
open behavior.behavior_tag behavior.canonical_step behavior.next_behavior_step

/-- One match of `Behavior.canonicalize`. -/
def canonicalStep : BehaviorTag → CanonicalStep
  | .Same | .Unhandled => .ReturnCurrent
  | .Deferred => .Expand
  | _ => .ReturnSelf

/-- `ActorAdapter.next`, with the `canonicalize` of its default case folded in. -/
def nextStep (tag : BehaviorTag) : NextBehaviorStep :=
  match tag with
  | .Unhandled => .Unhandled
  | .Failed => .Fail
  | .Stopped => .Stop
  | _ =>
    match canonicalStep tag with
    | .ReturnCurrent => .KeepCurrent
    | .Expand => .Resolve
    | .ReturnSelf => .Replace

/-- The behavior an actor runs after a step: whether it is still the current one. -/
def keepsCurrent : NextBehaviorStep → Bool
  | .KeepCurrent | .Unhandled => true
  | _ => false

end TypedBehaviorStep.Spec
