import HeavyQueueGuard
import RestartHistory.Funs

/-! Proofs of `HookOutcomeResolution::resolve` and `HookOutcomeResolution::is_failed`
in `crates/fraktor-actor-kernel-domain/src/supervision/hook_outcome_resolution.rs`
(#2193, PR 1 of #2191).

Source of specification (Quint master):
`crates/fraktor-actor/specs/actor_error_supervision.qnt`:
* `resolveOutcome(caughtPanic, returnedError, hasDeathPact)`:
  - `caughtPanic = true` → `DeathPact` if `hasDeathPact`, else `Panic`.
  - `caughtPanic = false ∧ returnedError = true` → `DeathPact` if `hasDeathPact`, else `ActorError`.
  - `caughtPanic = false ∧ returnedError = false` → `Completed`.
* `errorAndPanicConvergeIdentically`: every failure (`FailByError`, `FailByPanic`,
  `FailByPanicOverError`) resolves to a non-`Completed` outcome regardless of whether
  a panic catcher is installed (`std` vs `no_std`), and `Succeed` resolves to `Completed`.
* Negative controls:
  - `NoCatcherDropsActorError`: drops `Err(ActorError)` to `Completed` when `NoCatcher`.
  - Ignoring `DeathPact` on `Err(ActorError)` breaks the `DeathPact` override invariant.

Informal argument:
1. `resolve` branches exhaustively on the three booleans `caught_panic`,
   `returned_error`, and `has_death_pact`, returning `ok _` on every branch (totality
   and determinism).
2. Case analysis on `(caught_panic, returned_error, has_death_pact)` establishes exact
   equivalence with `resolveOutcome`, panic-over-error precedence, `DeathPact` override
   on both panic and `ActorError`, and `is_failed (resolve cp re dp) = ok (cp || re)`.
3. Witness tuples `(false, true, false)` and `(false, true, true)` refute broken
   mutants that drop `ActorError` or omit the `DeathPact` override on `ActorError`. -/

namespace HookOutcomeResolution.Spec

/-- Quint `actor_error_supervision::Resolution`. -/
inductive Resolution | completed | panic | actorError | deathPact
  deriving DecidableEq, Repr

/-- Direct translation of `actor_error_supervision::resolveOutcome`. -/
def resolveOutcome (caughtPanic returnedError hasDeathPact : Bool) : Resolution :=
  if caughtPanic then
    if hasDeathPact then .deathPact else .panic
  else if returnedError then
    if hasDeathPact then .deathPact else .actorError
  else
    .completed

/-- Negative-control mutant 1: drops `Err(ActorError)` to `completed` (e.g. on `no_std`). -/
def mutantDropsActorError (caughtPanic _returnedError hasDeathPact : Bool) : Resolution :=
  if caughtPanic then
    if hasDeathPact then .deathPact else .panic
  else
    .completed

/-- Negative-control mutant 2: ignores `hasDeathPact` when `returnedError` is `true`. -/
def mutantIgnoresDeathPactOnError (caughtPanic returnedError hasDeathPact : Bool) : Resolution :=
  if caughtPanic then
    if hasDeathPact then .deathPact else .panic
  else if returnedError then
    .actorError
  else
    .completed

end HookOutcomeResolution.Spec

namespace HookOutcomeResolution.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain HookOutcomeResolution.Spec
open supervision.hook_outcome_resolution

/-- Maps the Quint-derived specification resolution to the extracted Rust enum. -/
def toRust : Resolution → HookOutcomeResolution
  | .completed => .Completed
  | .panic => .Panic
  | .actorError => .ActorError
  | .deathPact => .DeathPact

/-- Exact correspondence between Rust `HookOutcomeResolution::resolve` and
Quint `actor_error_supervision::resolveOutcome` (implies totality and determinism). -/
theorem resolve_matches_quint_spec (caughtPanic returnedError hasDeathPact : Bool) :
    HookOutcomeResolution.resolve caughtPanic returnedError hasDeathPact =
      ok (toRust (resolveOutcome caughtPanic returnedError hasDeathPact)) := by
  cases caughtPanic <;> cases returnedError <;> cases hasDeathPact <;> rfl

/-- Totality: `HookOutcomeResolution::resolve` never fails or diverges. -/
theorem resolve_total (caughtPanic returnedError hasDeathPact : Bool) :
    ∃ out, HookOutcomeResolution.resolve caughtPanic returnedError hasDeathPact = ok out :=
  ⟨toRust (resolveOutcome caughtPanic returnedError hasDeathPact),
    resolve_matches_quint_spec caughtPanic returnedError hasDeathPact⟩

/-- Determinism: equal inputs produce identical `HookOutcomeResolution` values. -/
theorem resolve_deterministic (cp re dp : Bool) (out1 out2 : HookOutcomeResolution)
    (h1 : HookOutcomeResolution.resolve cp re dp = ok out1)
    (h2 : HookOutcomeResolution.resolve cp re dp = ok out2) :
    out1 = out2 := by
  rw [h1] at h2
  simpa using h2

/-- Panic precedence: when a panic occurs without `DeathPact`, `Panic` wins
even if `returned_error` is also `true`. -/
theorem resolve_panic_precedes_actor_error (returnedError : Bool) :
    HookOutcomeResolution.resolve true returnedError false = ok .Panic := by
  cases returnedError <;> rfl

/-- `DeathPact` override: whenever either panic or `ActorError` occurred and
`has_death_pact` is `true`, the resolution is `DeathPact`. -/
theorem resolve_death_pact_overrides_failure (caughtPanic returnedError : Bool)
    (hfail : caughtPanic = true ∨ returnedError = true) :
    HookOutcomeResolution.resolve caughtPanic returnedError true = ok .DeathPact := by
  cases caughtPanic <;> cases returnedError
  · cases hfail with
    | inl h => cases h
    | inr h => cases h
  · rfl
  · rfl
  · rfl

/-- Normal completion ignores a spurious `has_death_pact` flag. -/
theorem resolve_completed_ignores_spurious_death_pact (hasDeathPact : Bool) :
    HookOutcomeResolution.resolve false false hasDeathPact = ok .Completed := by
  cases hasDeathPact <;> rfl

/-- Exact correspondence between `is_failed` and `caughtPanic || returnedError`. -/
theorem resolve_is_failed_iff (caughtPanic returnedError hasDeathPact : Bool) :
    (do
      let r ← HookOutcomeResolution.resolve caughtPanic returnedError hasDeathPact
      HookOutcomeResolution.is_failed r) = ok (caughtPanic || returnedError) := by
  cases caughtPanic <;> cases returnedError <;> cases hasDeathPact <;>
    simp [HookOutcomeResolution.resolve, HookOutcomeResolution.is_failed]

/-- Negative control 1: dropping `ActorError` violates `resolveOutcome` on
`(caughtPanic = false, returnedError = true, hasDeathPact = false)`. -/
theorem negative_control_drops_actor_error_rejected :
    ∃ cp re dp, mutantDropsActorError cp re dp ≠ resolveOutcome cp re dp := by
  refine ⟨false, true, false, ?_⟩
  decide

/-- Negative control 2: ignoring `DeathPact` on `ActorError` violates `resolveOutcome` on
`(caughtPanic = false, returnedError = true, hasDeathPact = true)`. -/
theorem negative_control_ignores_death_pact_on_error_rejected :
    ∃ cp re dp, mutantIgnoresDeathPactOnError cp re dp ≠ resolveOutcome cp re dp := by
  refine ⟨false, true, true, ?_⟩
  decide

end HookOutcomeResolution.Proofs
