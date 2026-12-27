import LeaseHeartbeat.Generated
import LeaseHeartbeat.Spec

/-! The extracted rule is the one of `lease_contract.qnt` for every pair of `u128` values, and
what that rule means for the timeouts of Pekko v2.0.0 `TimeoutSettings.scala:22-31`. -/

namespace LeaseHeartbeat.Proofs

open Aeneas Aeneas.Std Result fraktor_coordination
open LeaseHeartbeat.Spec

/-- `heartbeat_interval` refines `accepted`. It neither overflows nor panics. -/
theorem heartbeat_interval_spec (timeout : Std.U128) (configured : Option Std.U128) :
    lease.heartbeat_rule.heartbeat_interval timeout configured
      ⦃ r => r.map (·.val) = accepted timeout.val (configured.map (·.val)) ⦄ := by
  unfold lease.heartbeat_rule.heartbeat_interval
  cases configured with
  | some interval =>
    simp only
    step as ⟨half, hhalf⟩
    by_cases h : interval.val < timeout.val / 2
    · have : interval < half := by scalar_tac
      simp [WP.spec_ok, accepted, chosen, h, this]
    · have : ¬ interval < half := by scalar_tac
      simp [WP.spec_ok, accepted, chosen, h, this]
  | none =>
    step as ⟨tenth, htenth⟩
    have hleast : lease.heartbeat_rule.LEAST_DERIVED_INTERVAL.val = leastDerivedInterval := by
      simp [global_simps, leastDerivedInterval]
    by_cases hd : tenth > lease.heartbeat_rule.LEAST_DERIVED_INTERVAL
    · have hc : tenth.val = derivedInterval timeout.val := by
        unfold derivedInterval; scalar_tac
      simp only [hd, ite_true]
      step as ⟨half, hhalf⟩
      by_cases h : tenth < half
      · have : derivedInterval timeout.val < timeout.val / 2 := by scalar_tac
        simp [WP.spec_ok, accepted, chosen, h, this, hc]
      · have : ¬ derivedInterval timeout.val < timeout.val / 2 := by scalar_tac
        simp [WP.spec_ok, accepted, chosen, h, this]
    · have hc : lease.heartbeat_rule.LEAST_DERIVED_INTERVAL.val = derivedInterval timeout.val := by
        unfold derivedInterval; scalar_tac
      simp only [hd, ite_false]
      step as ⟨half, hhalf⟩
      by_cases h : lease.heartbeat_rule.LEAST_DERIVED_INTERVAL < half
      · have : derivedInterval timeout.val < timeout.val / 2 := by scalar_tac
        simp [WP.spec_ok, accepted, chosen, h, this, hc]
      · have : ¬ derivedInterval timeout.val < timeout.val / 2 := by scalar_tac
        simp [WP.spec_ok, accepted, chosen, h, this]

/-- A configured interval is accepted exactly when the timeout is long enough for two intervals
and two more nanoseconds, because the half is cut off (`TimeoutSettings.scala:29`). -/
theorem configured_is_accepted_iff (timeout interval : Nat) :
    accepted timeout (some interval) = some interval ↔ 2 * (interval + 1) ≤ timeout := by
  by_cases h : interval < timeout / 2
  · simp [accepted, chosen, h]; scalar_tac
  · simp [accepted, chosen, h]; scalar_tac

/-- An accepted interval is the configured one: the rule never changes it. -/
theorem configured_is_kept (timeout interval answer : Nat)
    (h : accepted timeout (some interval) = some answer) : answer = interval := by
  by_cases hi : interval < timeout / 2
  · simp [accepted, chosen, hi] at h; scalar_tac
  · simp [accepted, chosen, hi] at h

/-- The empty string is refused exactly for timeouts below 10.000000002 seconds: up to there the
least derived interval of five seconds is not shorter than the half. -/
theorem derived_is_refused_iff (timeout : Nat) :
    accepted timeout none = none ↔ timeout < 10000000002 := by
  by_cases h : derivedInterval timeout < timeout / 2
  · simp only [accepted, chosen, h, ite_true, reduceCtorEq, false_iff]
    unfold derivedInterval leastDerivedInterval at h
    scalar_tac
  · simp only [accepted, chosen, h, ite_false, true_iff]
    unfold derivedInterval leastDerivedInterval at h
    scalar_tac

/-- The accepted interval of the empty string is at least five seconds, and it is longer only when
it is a tenth of the timeout (`TimeoutSettings.scala:26`). -/
theorem derived_is_a_tenth_or_five_seconds (timeout answer : Nat)
    (h : accepted timeout none = some answer) :
    5000000000 ≤ answer ∧ (answer = 5000000000 ∨ answer = timeout / 10) := by
  by_cases hd : derivedInterval timeout < timeout / 2
  · simp only [accepted, chosen, hd, ite_true, Option.some.injEq] at h
    unfold derivedInterval leastDerivedInterval at h
    scalar_tac
  · simp [accepted, chosen, hd] at h

/-- Every accepted interval leaves room for two heartbeats before the timeout ends. -/
theorem two_heartbeats_fit (timeout : Nat) (configured : Option Nat) (answer : Nat)
    (h : accepted timeout configured = some answer) : 2 * answer < timeout := by
  by_cases hc : chosen timeout configured < timeout / 2
  · simp only [accepted, hc, ite_true, Option.some.injEq] at h
    scalar_tac
  · simp [accepted, hc] at h

end LeaseHeartbeat.Proofs
