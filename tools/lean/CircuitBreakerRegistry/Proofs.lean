import HeavyQueueGuard
import CircuitBreakerRegistry.Spec
import RestartHistory.Funs

/- The proofs follow circuit_breaker_registry.qnt: resolveSetting chooses the
first supplied field, matchesAllowlist checks the one name chosen by
allowlistClass, and millisRepresentable bounds wholeMillis. The refinement theorems compare those rules with the extracted Rust functions. -/
namespace CircuitBreakerRegistry.Proofs

open CircuitBreakerRegistry.Spec
open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain
open pattern.circuit_breaker_duration_millis pattern.circuit_breaker_failure_class
open pattern.resolve_circuit_breaker_setting

/-- A supplied setting wins, including an explicitly empty allowlist. -/
theorem named_setting_wins (named reference : α) (fallback : Option α) :
    resolveSetting (some named) fallback reference = named := rfl

/-- An omitted field inherits first from the default section and then from the reference. -/
theorem omitted_setting_inherits (fallback : Option α) (reference : α) :
    resolveSetting none fallback reference = fallback.getD reference := by
  cases fallback <;> rfl

/-- A direct exception matches exactly its class. -/
theorem direct_exception_uses_its_class (className : String) (names : List String) :
    matchesAllowlist (.direct className) names = names.contains className := rfl

/-- A completion exception matches exactly its immediate cause's class. -/
theorem completion_uses_its_cause (cause : String) (names : List String) :
    matchesAllowlist (.completion (some cause)) names = names.contains cause := rfl

/-- A completion exception without a cause never matches. -/
theorem completion_without_cause_is_not_allowed (names : List String) :
    matchesAllowlist (.completion none) names = false := rfl

/-- The input is truncated to whole milliseconds before the finite-duration check. -/
theorem duration_truncates_when_representable {nanos : Nat} (h : millisRepresentable nanos) :
    normalizeDuration nanos = some (nanos / 1000000) := by
  simp [normalizeDuration, h]

/-- No overflowing duration produces a finite millisecond value. -/
theorem duration_rejects_overflow {nanos : Nat} (h : ¬ millisRepresentable nanos) :
    normalizeDuration nanos = none := by
  simp [normalizeDuration, h]

/-- The extracted Rust fallback returns the value in the first section that supplies it. -/
theorem resolve_setting_refines (named fallback : Option α) (reference : α) :
    resolve_circuit_breaker_setting named fallback reference ⦃ r =>
      r = resolveSetting named fallback reference ⦄ := by
  cases named <;> cases fallback <;> simp [resolve_circuit_breaker_setting, resolveSetting, WP.spec_ok]

private def failureClass : CircuitBreakerFailureClass → FailureClass Str
  | .Direct className => .direct className
  | .Completion cause => .completion cause

/-- The extracted Rust selector reads a direct class or the immediate completion cause. -/
theorem allowlist_class_refines (error : CircuitBreakerFailureClass) :
    error.allowlist_class ⦃ r => r = allowlistClass (failureClass error) ⦄ := by
  cases error <;> simp [CircuitBreakerFailureClass.allowlist_class, failureClass, allowlistClass, WP.spec_ok]

/-- Division and the range test implement the model before narrowing the result to u64. -/
theorem duration_refines (nanos : U128) :
    circuit_breaker_duration_millis nanos ⦃ r =>
      r.map (·.val) = normalizeDuration nanos.val ⦄ := by
  unfold circuit_breaker_duration_millis
  step as ⟨millis, hmillis⟩
  have maxVal : core.num.I64.MAX.val = 9223372036854775807 := by decide
  have maxFits : 0 ≤ core.num.I64.MAX.val ∧ core.num.I64.MAX.val ≤ UScalar.max .U128 := by
    rw [maxVal, UScalar.max_UScalarTy_U128_eq, U128.max_eq]
    decide
  step with IScalar.hcast_inBounds_spec .U128 core.num.I64.MAX maxFits as ⟨maximum, hmaximum⟩
  step as ⟨limit, hlimit⟩
  have hmax : maximum.val = 9223372036854775807 := by scalar_tac
  have hbound : limit.val = 9223372036854 := by simpa [hmax] using hlimit
  split
  · rename_i fits
    have hcast : millis.val ≤ UScalar.max .U64 := by
      rw [UScalar.max_UScalarTy_U64_eq, U64.max_eq]
      scalar_tac
    step with UScalar.cast_inBounds_spec .U64 millis hcast as ⟨result, hresult⟩
    have valid : millisRepresentable nanos.val := by
      unfold millisRepresentable
      scalar_tac
    simp [normalizeDuration, valid, hresult, hmillis]
  · rename_i over
    have invalid : ¬ millisRepresentable nanos.val := by
      unfold millisRepresentable
      scalar_tac
    simp [normalizeDuration, invalid]

end CircuitBreakerRegistry.Proofs
