import HeavyQueueGuard
/-
Proofs about `CircuitBreakerMachine` and `ResetTimeoutBackoff`
(`crates/fraktor-actor-kernel-domain/src/pattern/`, #1775), against the Spec translated from
`crates/fraktor-actor/specs/circuit_breaker.qnt`:

| `circuit_breaker.qnt`                     | theorem                                   |
|-------------------------------------------|-------------------------------------------|
| `tripsAt`                                 | `trips_at_refines`                        |
| `admits` and the probe taking of `admit`  | `admit_refines`, `admit_takes_the_probe_once` |
| `callSucceeds`                            | `call_succeeded_refines`                  |
| `callFails`                               | `call_failed_refines`                     |
| `resetTimerFires` (its `transition`)      | `reset_timeout_elapsed_refines`           |
| `closedBelowMax`                          | `closed_below_max_call_failed`, `closed_below_max_call_succeeded`, `closed_below_max_reset_timeout_elapsed`, `closed_below_max_admit` |
| `singleProbe` (the probe is taken once)   | `admit_takes_the_probe_once`              |
| `advanceResetTimeout`                     | `advance_refines`                         |
| `resetTimeoutBounded`                     | `advance_bounded`                         |
| `remainingAfter`                          | `remaining_refines`                       |
| `enter(b, Closed)` of the reset timeout   | `reset_returns_to_configured`             |

Each `_refines` theorem says that the Rust function returns the model's answer and moves to the
model's state, read through `abs`. `call_failed_refines` assumes what the model assumes: the
failure count is below the `u32` maximum (the model counts in unbounded integers, the code
saturates).
-/
import RestartHistory.Funs
import RestartHistory.Proofs
import CircuitBreaker.Spec

namespace CircuitBreaker.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain
open pattern.circuit_breaker_machine pattern.circuit_breaker_phase pattern.reset_timeout_backoff

/-! ## The Rust state read as the model's -/

@[simp] def absPhase : CircuitBreakerPhase → Spec.Phase
  | .Closed => .closed
  | .Open => .opened
  | .HalfOpen => .halfOpen

def abs (m : CircuitBreakerMachine) : Spec.Machine :=
  { maxFailures := m.max_failures.val
    phase := absPhase m.phase
    failureCount := m.failure_count.val
    probeAvailable := m.probe_available }

/- Informal: every case of the phase, the source and the target, read through the discriminants
of the derived `PartialEq`, ends in the model's `transition`. -/
theorem transition_refines (self : CircuitBreakerMachine) («from» target : CircuitBreakerPhase) :
    CircuitBreakerMachine.transition self «from» target ⦃ r =>
      (r.1.map absPhase, abs r.2) = Spec.transition (abs self) (absPhase «from») (absPhase target) ⦄ := by
  obtain ⟨mf, ph, fc, pa⟩ := self
  cases ph <;> cases «from» <;> cases target <;>
    simp [CircuitBreakerMachine.transition, CircuitBreakerMachine.enter,
      CircuitBreakerPhase.Insts.CoreCmpPartialEqCircuitBreakerPhase.eq,
      CircuitBreakerPhase.read_discriminant, WP.spec_ok, abs, absPhase, Spec.transition, Spec.enter]

/-! ## `CircuitBreakerMachine` against the model -/

theorem trips_at_refines (count max_failures : Std.U32) :
    CircuitBreakerMachine.trips_at count max_failures ⦃ r =>
      r = Spec.tripsAt count.val max_failures.val ⦄ := by
  unfold CircuitBreakerMachine.trips_at Spec.tripsAt
  simp [WP.spec_ok, UScalar.eq_equiv]

/- Informal: Closed and Open answer without touching the probe; half-open answers with the probe
and takes it. -/
theorem admit_refines (self : CircuitBreakerMachine) :
    CircuitBreakerMachine.admit self ⦃ r =>
      (r.1, abs r.2) = Spec.admit (abs self) ⦄ := by
  obtain ⟨mf, ph, fc, pa⟩ := self
  cases ph <;> cases pa <;>
    simp [CircuitBreakerMachine.admit, WP.spec_ok, abs, absPhase, Spec.admit, Spec.admits]

/- Informal: a half-open breaker with its probe admits once and then refuses, so its epoch lets
one call through (`singleProbe`). -/
theorem admit_takes_the_probe_once (self : CircuitBreakerMachine)
    (hphase : self.phase = .HalfOpen) (hprobe : self.probe_available = true) :
    CircuitBreakerMachine.admit self ⦃ r =>
      r.1 = true ∧ r.2.probe_available = false ∧
      CircuitBreakerMachine.admit r.2 = ok (false, r.2) ⦄ := by
  obtain ⟨mf, ph, fc, pa⟩ := self
  simp only at hphase hprobe
  subst hphase hprobe
  simp [CircuitBreakerMachine.admit, WP.spec_ok]

theorem call_succeeded_refines (self : CircuitBreakerMachine) (origin : CircuitBreakerPhase) :
    CircuitBreakerMachine.call_succeeded self origin ⦃ r =>
      (r.1.map absPhase, abs r.2) = Spec.callSucceeds (abs self) (absPhase origin) ⦄ := by
  obtain ⟨mf, ph, fc, pa⟩ := self
  cases ph <;> cases origin <;>
    simp [CircuitBreakerMachine.call_succeeded, CircuitBreakerMachine.transition,
      CircuitBreakerMachine.enter, CircuitBreakerPhase.Insts.CoreCmpPartialEqCircuitBreakerPhase.eq,
      CircuitBreakerPhase.read_discriminant, WP.spec_ok, abs, absPhase, Spec.callSucceeds,
      Spec.transition, Spec.enter]

/- Informal: below the `u32` maximum the saturating increment is the model's `+ 1`, so the trip
check `count == max` is the model's `tripsAt`; the trip is `transition(Closed, Open)` of the
counted state, and the other origins do not count. -/
theorem call_failed_refines (self : CircuitBreakerMachine) (origin : CircuitBreakerPhase)
    (hc : self.failure_count.val < UScalar.max .U32) :
    CircuitBreakerMachine.call_failed self origin ⦃ r =>
      (r.1.map absPhase, abs r.2) = Spec.callFails (abs self) (absPhase origin) ⦄ := by
  have hsat := RestartHistory.Proofs.saturating_add_one self.failure_count hc
  obtain ⟨mf, ph, fc, pa⟩ := self
  simp only at hsat
  cases ph <;> cases origin <;>
    simp [CircuitBreakerMachine.call_failed, CircuitBreakerMachine.trips_at,
      CircuitBreakerMachine.transition, CircuitBreakerMachine.enter,
      CircuitBreakerPhase.Insts.CoreCmpPartialEqCircuitBreakerPhase.eq,
      CircuitBreakerPhase.read_discriminant, lift, WP.spec_ok, abs, absPhase, Spec.callFails,
      Spec.tripsAt, Spec.transition, Spec.enter, UScalar.eq_equiv, hsat]
  split_ifs <;> simp_all

theorem reset_timeout_elapsed_refines (self : CircuitBreakerMachine) :
    CircuitBreakerMachine.reset_timeout_elapsed self ⦃ r =>
      (r.1.map absPhase, abs r.2) = Spec.resetTimeoutElapsed (abs self) ⦄ := by
  unfold CircuitBreakerMachine.reset_timeout_elapsed Spec.resetTimeoutElapsed
  exact transition_refines self .Open .HalfOpen

/-! ## `closedBelowMax` is kept by every step of the model -/

/- Informal: a closed-origin failure counts one more; if that reaches the limit the breaker
leaves Closed, otherwise the new count is at most the limit and not equal to it. A failure of
another origin can only enter Open. -/
theorem closed_below_max_call_failed (m : Spec.Machine) (origin : Spec.Phase)
    (h : Spec.ClosedBelowMax m) : Spec.ClosedBelowMax (Spec.callFails m origin).2 := by
  obtain ⟨mf, ph, fc, pa⟩ := m
  unfold Spec.ClosedBelowMax at *
  simp only at h
  cases origin <;> cases ph <;> simp [Spec.callFails, Spec.tripsAt, Spec.transition, Spec.enter]
  all_goals (try split_ifs) <;> simp_all
  scalar_tac

/- Informal: success starts the count again or closes the breaker with a zero count, which is
below a positive limit. -/
theorem closed_below_max_call_succeeded (m : Spec.Machine) (origin : Spec.Phase)
    (hmax : 0 < m.maxFailures) (h : Spec.ClosedBelowMax m) :
    Spec.ClosedBelowMax (Spec.callSucceeds m origin).2 := by
  obtain ⟨mf, ph, fc, pa⟩ := m
  unfold Spec.ClosedBelowMax at *
  simp only at h hmax
  cases origin <;> cases ph <;>
    simp [Spec.callSucceeds, Spec.transition, Spec.enter, hmax] <;> simp_all

theorem closed_below_max_reset_timeout_elapsed (m : Spec.Machine) (h : Spec.ClosedBelowMax m) :
    Spec.ClosedBelowMax (Spec.resetTimeoutElapsed m).2 := by
  obtain ⟨mf, ph, fc, pa⟩ := m
  unfold Spec.ClosedBelowMax at *
  cases ph <;> simp_all [Spec.resetTimeoutElapsed, Spec.transition, Spec.enter]

theorem closed_below_max_admit (m : Spec.Machine) (h : Spec.ClosedBelowMax m) :
    Spec.ClosedBelowMax (Spec.admit m).2 := by
  obtain ⟨mf, ph, fc, pa⟩ := m
  unfold Spec.ClosedBelowMax at *
  cases ph <;> cases pa <;> simp_all [Spec.admit, Spec.admits]

/-! ## `ResetTimeoutBackoff` against the model, in nanoseconds -/

/- Informal: `max ≤ candidate` is the derived `le` of the nanoseconds; the current timeout stays
when the candidate reaches the maximum and becomes the candidate otherwise. -/
theorem advance_refines (self : ResetTimeoutBackoff) (candidate : core.time.Duration) :
    ResetTimeoutBackoff.advance self candidate ⦃ r =>
      r.current.toNanos = Spec.advanceResetTimeout self.current.toNanos candidate.toNanos
        self.max_reset_timeout.toNanos ∧
      r.reset_timeout = self.reset_timeout ∧ r.max_reset_timeout = self.max_reset_timeout ⦄ := by
  unfold ResetTimeoutBackoff.advance Spec.advanceResetTimeout
  rw [RestartHistory.Proofs.partial_cmp_le]
  by_cases h : self.max_reset_timeout.toNanos ≤ candidate.toNanos <;> simp [h, WP.spec_ok]

theorem advance_bounded (self : ResetTimeoutBackoff) (candidate : core.time.Duration) :
    ResetTimeoutBackoff.advance self candidate ⦃ r =>
      r.current = self.current ∨ r.current.toNanos < self.max_reset_timeout.toNanos ⦄ := by
  unfold ResetTimeoutBackoff.advance
  rw [RestartHistory.Proofs.partial_cmp_le]
  by_cases h : self.max_reset_timeout.toNanos ≤ candidate.toNanos
  · simp [h, WP.spec_ok]
  · simp [h, WP.spec_ok]
    scalar_tac

theorem remaining_refines (self : ResetTimeoutBackoff) (elapsed : core.time.Duration) :
    ResetTimeoutBackoff.remaining self elapsed ⦃ r =>
      r.toNanos = Spec.remainingAfter self.current.toNanos elapsed.toNanos ⦄ := by
  unfold ResetTimeoutBackoff.remaining Spec.remainingAfter
  obtain ⟨d, hd, hdv⟩ := RestartHistory.Proofs.saturating_sub_toNanos self.current elapsed
  rw [hd]
  simp only [WP.spec_ok, hdv]
  split <;> scalar_tac

theorem reset_returns_to_configured (self : ResetTimeoutBackoff) :
    ResetTimeoutBackoff.reset self ⦃ r =>
      r.current = self.reset_timeout ∧ r.reset_timeout = self.reset_timeout ∧
      r.max_reset_timeout = self.max_reset_timeout ⦄ := by
  unfold ResetTimeoutBackoff.reset
  simp [WP.spec_ok]

end CircuitBreaker.Proofs
