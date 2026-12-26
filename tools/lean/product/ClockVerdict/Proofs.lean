import RestartHistory.Funs
import ClockVerdict.Spec

/-! Proofs about `ClockVerdict::decide` (`crates/actor/kernel-domain/src/actor/clock_verdict.rs`, #3053),
against the Spec translated from `crates/actor/kernel/specs/impl/system_clock_requirement_impl.qnt`:

| `system_clock_requirement_impl.qnt` | theorem |
|---|---|
| `clockVerdict`, the `Accept` branch of `create` | `accept_iff_a_source_is_there` |
| `clockVerdict`, the `Refuse` branch of `create` | `refuse_iff_no_source_is_there` |
| `mutantCreateWithoutClock` | `refutes_mutant_always_accepts` |
| `mutantCreateAsksTheBoundaryAlone` | `refutes_mutant_asks_the_boundary_alone` |

`isThere` is any assignment, so the theorems cover all eight inputs. -/

namespace ClockVerdict.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain ClockVerdict.Spec

/-- `ClockVerdict::decide` on the presence of each source. -/
def decideOn (isThere : Source → Bool) : Result actor.clock_verdict.ClockVerdict :=
  actor.clock_verdict.ClockVerdict.decide (isThere .boundaryClock) (isThere .clockSetup)
    (isThere .schedulerSetup)

/- Informal: a source that is there is one of the three, and each of them alone leads to `Accept`.
Without any, every branch falls through to `Refuse`. -/
theorem accept_iff_a_source_is_there (isThere : Source → Bool) :
    decideOn isThere = ok .Accept ↔ MayStart isThere := by
  unfold decideOn actor.clock_verdict.ClockVerdict.decide
  constructor
  · intro h
    cases hb : isThere .boundaryClock with
    | true => exact ⟨.boundaryClock, hb⟩
    | false =>
      cases hc : isThere .clockSetup with
      | true => exact ⟨.clockSetup, hc⟩
      | false =>
        cases hs : isThere .schedulerSetup with
        | true => exact ⟨.schedulerSetup, hs⟩
        | false => simp [hb, hc, hs] at h
  · rintro ⟨source, h⟩
    cases source <;> simp [h]

theorem refuse_iff_no_source_is_there (isThere : Source → Bool) :
    decideOn isThere = ok .Refuse ↔ ¬MayStart isThere := by
  rw [← accept_iff_a_source_is_there]
  unfold decideOn actor.clock_verdict.ClockVerdict.decide
  cases isThere .boundaryClock <;> cases isThere .clockSetup <;> cases isThere .schedulerSetup <;>
    simp

/-- Negative control: a start that never asks accepts a system without a clock. -/
theorem refutes_mutant_always_accepts :
    ¬∀ isThere, mutantAlwaysAccepts isThere = true ↔ MayStart isThere := by
  intro h
  obtain ⟨_, hsource⟩ := (h fun _ => false).mp rfl
  exact Bool.false_ne_true hsource

/-- Negative control: a start that asks the boundary alone refuses a system with a `ClockSetup`. -/
theorem refutes_mutant_asks_the_boundary_alone :
    ¬∀ isThere, mutantAsksTheBoundaryAlone isThere = true ↔ MayStart isThere := by
  intro h
  have hstart : MayStart (fun source => decide (source = .clockSetup)) := ⟨.clockSetup, rfl⟩
  exact Bool.false_ne_true ((h _).mpr hstart)

end ClockVerdict.Proofs
