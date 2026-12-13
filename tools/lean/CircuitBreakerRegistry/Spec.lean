import HeavyQueueGuard

/- Translation of resolveSetting, allowlistClass, matchesAllowlist and
millisRepresentable in crates/fraktor-actor/specs/circuit_breaker_registry.qnt. -/
namespace CircuitBreakerRegistry.Spec

def resolveSetting (named fallback : Option α) (reference : α) : α :=
  match named with
  | some value => value
  | none => match fallback with
    | some value => value
    | none => reference

inductive FailureClass (α : Type) where
  | direct : α → FailureClass α
  | completion : Option α → FailureClass α

def allowlistClass : FailureClass α → Option α
  | .direct name => some name
  | .completion cause => cause

def matchesAllowlist (error : FailureClass String) (names : List String) : Bool :=
  (allowlistClass error).any names.contains

abbrev millisRepresentable (nanos : Nat) : Prop :=
  nanos / 1000000 ≤ 9223372036854

def normalizeDuration (nanos : Nat) : Option Nat :=
  if millisRepresentable nanos then some (nanos / 1000000) else none

end CircuitBreakerRegistry.Spec
