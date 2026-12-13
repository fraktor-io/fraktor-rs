import HeavyQueueGuard
/-! A hand-written model of `round_up` on nanoseconds, compared with Rust by `tools/lean/correspondence` (#1148). -/

namespace RoundUpModel

def maxNanos : Nat := (2 ^ 64 - 1) * 1000000000 + 999999999

def roundUp (delay tick : Nat) : Nat :=
  if delay = 0 ∨ tick = 0 then delay else min ((delay + tick - 1) / tick * tick) maxNanos

theorem roundUp_on_grid (delay tick : Nat) (hd : delay ≠ 0) (ht : tick ≠ 0)
    (hfit : (delay + tick - 1) / tick * tick ≤ maxNanos) :
    tick ∣ roundUp delay tick ∧ delay ≤ roundUp delay tick ∧ roundUp delay tick < delay + tick := by
  unfold roundUp
  simp only [hd, ht, or_self, ite_false]
  rw [Nat.min_eq_left hfit]
  have h1 := Nat.div_add_mod (delay + tick - 1) tick
  have h2 := Nat.mod_lt (delay + tick - 1) (Nat.pos_of_ne_zero ht)
  rw [Nat.mul_comm] at h1
  refine ⟨Nat.dvd_mul_left _ _, ?_⟩
  generalize (delay + tick - 1) / tick * tick = m at h1 ⊢
  omega

theorem roundUp_saturates (delay tick : Nat) (hd : delay ≠ 0) (ht : tick ≠ 0)
    (hover : maxNanos < (delay + tick - 1) / tick * tick) : roundUp delay tick = maxNanos := by
  unfold roundUp
  simp only [hd, ht, or_self, ite_false]
  rw [Nat.min_eq_right (by omega)]

/-- Inputs for the correspondence check: boundaries around ticks and the saturation edge,
and a fixed linear congruential sequence, kept within what a `Duration` holds. -/
def cases : List (Nat × Nat) :=
  let ticks := [1, 2, 7, 1000, 999999999, 1000000000, 1000000001, 10000000, 2 ^ 40, maxNanos]
  let edges := ticks.flatMap fun t =>
    [0, 1, t - 1, t, t + 1, 2 * t - 1, 2 * t, maxNanos - t, maxNanos - 1, maxNanos].map (·, t)
  let lcg := (List.range 2000).foldl (fun (acc : List (Nat × Nat) × Nat) _ =>
      let s1 := (acc.2 * 6364136223846793005 + 1442695040888963407) % 2 ^ 64
      let s2 := (s1 * 6364136223846793005 + 1442695040888963407) % 2 ^ 64
      ((s1 % (maxNanos + 1), s2 % 2 ^ (s1 % 64) + 1) :: acc.1, s2)) ([], 0x1148)
  ([(0, 0), (5, 0)] ++ edges ++ lcg.1).filter fun (d, t) => d ≤ maxNanos ∧ t ≤ maxNanos

def main : IO Unit := do
  for (d, t) in cases do
    IO.println s!"{d} {t} {roundUp d t}"

end RoundUpModel

def main : IO Unit := RoundUpModel.main
