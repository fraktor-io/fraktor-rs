import ManualRegistration.Spec

/-! Source: crates/actor-testkit/bundle/specs/interface/explicitly_triggered_scheduler_contract.qnt,
    registrationFits and registrationBoundaries. -/

namespace ManualRegistration

variable {limit now delay period : Nat}

theorem zeroPeriod : ¬ fits limit now delay (some 0) := by
  simp [fits]

theorem firstOverflow (h : limit < now + delay) (interval : Option Nat) :
    ¬ fits limit now delay interval := by
  intro accepted
  exact Nat.not_le_of_lt h accepted.1

theorem immediateRepeat :
    fits limit now 0 (some period) ↔ 0 < period ∧ now + period ≤ limit := by
  constructor
  · intro h
    exact ⟨h.2.1, h.2.2 rfl⟩
  · intro h
    exact ⟨Nat.le_trans (Nat.le_add_right now period) h.2, h.1, fun _ => h.2⟩

theorem nextOverflow (h : limit < now + period) :
    ¬ fits limit now 0 (some period) := by
  intro accepted
  exact Nat.not_le_of_lt h (immediateRepeat.mp accepted).2

theorem delayedRepeat (h : 0 < delay) :
    fits limit now delay (some period) ↔ now + delay ≤ limit ∧ 0 < period := by
  simp [fits, Nat.ne_of_gt h]

theorem lastDeadline : fits (now + delay) now delay none := by
  simp [fits]

end ManualRegistration
