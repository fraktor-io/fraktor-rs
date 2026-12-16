import HeavyQueueGuard

namespace ManualRegistration

/-- Nanoseconds up to the largest representable duration. A missing period is a one-shot. -/
def fits (limit now delay : Nat) (period : Option Nat) : Prop :=
  now + delay ≤ limit ∧ match period with
  | none => True
  | some p => 0 < p ∧ (delay = 0 → now + p ≤ limit)

end ManualRegistration
