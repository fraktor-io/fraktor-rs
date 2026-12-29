import StreamDomain.Funs
import StreamDomain.TimerNumbers

/-
The length and the unit in which a substream writes its subscription timeout, proved for every `u128` number of
nanoseconds.

Apache Pekko v2.0.0 writes the timeout with `FiniteDuration.toString` (`StreamOfStreams.scala:933-937`), which keeps
the length and the unit that the value was built with, and it builds the timeout of the settings from a whole number
of milliseconds (`getDuration("timeout", TimeUnit.MILLISECONDS).millis`, `ActorMaterializer.scala:399`).
-/

namespace StreamDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev TimeoutLength := substream.timeout_length.TimeoutLength

/-- The nanoseconds of one unit (`java.util.concurrent.TimeUnit.toNanos(1)`). -/
def nanosOf : substream.timeout_unit.TimeoutUnit → Nat
  | .Milliseconds => 10 ^ 6
  | .Microseconds => 10 ^ 3
  | .Nanoseconds => 1

/- Informal: every number of nanoseconds has a length and a unit. The length counts whole units without a remainder.
The unit is milliseconds when they divide the value, else microseconds when they do, else nanoseconds. -/
theorem timeout_length_is_exact (n : U128) :
    ∃ t : TimeoutLength, substream.timeout_length.TimeoutLength.of_nanos n = ok t ∧
      t.length.val * nanosOf t.unit = n.val ∧
      (t.unit = .Milliseconds ↔ 10 ^ 6 ∣ n.val) ∧
      (t.unit = .Microseconds ↔ ¬ 10 ^ 6 ∣ n.val ∧ 10 ^ 3 ∣ n.val) := by
  unfold substream.timeout_length.TimeoutLength.of_nanos
  have hm : substream.timeout_length.NANOS_PER_MILLI.val = 10 ^ 6 := by
    simp [substream.timeout_length.NANOS_PER_MILLI]
  have hu : substream.timeout_length.NANOS_PER_MICRO.val = 10 ^ 3 := by
    simp [substream.timeout_length.NANOS_PER_MICRO]
  obtain ⟨q, hq, vq⟩ := ok_of_spec (U128.div_spec n (y := substream.timeout_length.NANOS_PER_MILLI) (by simp [hm]))
  obtain ⟨p, hp, vp⟩ := ok_of_spec (U128.div_spec n (y := substream.timeout_length.NANOS_PER_MICRO) (by simp [hu]))
  rw [hm] at vq
  rw [hu] at vp
  have multiple : ∀ m : U128, core.num.U128.is_multiple_of n m = ok (decide (m.val ∣ n.val)) := by
    intro m
    simp only [core.num.U128.is_multiple_of, UScalar.is_multiple_of, Nat.dvd_iff_mod_eq_zero]
    rfl
  rw [multiple, multiple, hm, hu]
  by_cases h6 : 10 ^ 6 ∣ n.val
  · refine ⟨{ length := q, unit := .Milliseconds }, by rw [decide_eq_true h6]; simp [hq], ?_, iff_of_true rfl h6,
      iff_of_false nofun fun h => h.1 h6⟩
    simp only [nanosOf, vq]
    exact Nat.div_mul_cancel h6
  · by_cases h3 : 10 ^ 3 ∣ n.val
    · refine ⟨{ length := p, unit := .Microseconds }, by rw [decide_eq_false h6, decide_eq_true h3]; simp [hp], ?_,
        iff_of_false nofun h6, iff_of_true rfl ⟨h6, h3⟩⟩
      simp only [nanosOf, vp]
      exact Nat.div_mul_cancel h3
    · exact ⟨{ length := n, unit := .Nanoseconds }, by rw [decide_eq_false h6, decide_eq_false h3]; simp,
        by simp [nanosOf], iff_of_false nofun h6, iff_of_false nofun fun h => h3 h.2⟩

/- Informal: a timeout that was built from `millis` milliseconds is written as `millis` in milliseconds, as in Pekko.
It never becomes "5 seconds" (`ActorMaterializer.scala:399`, `StreamOfStreams.scala:933-937`). -/
theorem timeout_of_milliseconds_keeps_its_length_and_unit (n : U128) (millis : Nat) (h : n.val = millis * 10 ^ 6) :
    ∃ t : TimeoutLength, substream.timeout_length.TimeoutLength.of_nanos n = ok t ∧
      t.unit = .Milliseconds ∧ t.length.val = millis := by
  obtain ⟨t, he, hv, hu, -⟩ := timeout_length_is_exact n
  have unit : t.unit = .Milliseconds := hu.mpr ⟨millis, by rw [h, Nat.mul_comm]⟩
  refine ⟨t, he, unit, ?_⟩
  rw [unit, h, nanosOf] at hv
  exact Nat.eq_of_mul_eq_mul_right (by decide) hv

/- Informal: the name of the unit is singular for the length one and for no other length, zero included. -/
theorem timeout_unit_is_singular_iff_one (t : TimeoutLength) :
    substream.timeout_length.TimeoutLength.is_singular t = ok (decide (t.length.val = 1)) := by
  have one : t.length = 1#u128 ↔ t.length.val = 1 := by
    constructor
    · intro h; rw [h]; rfl
    · intro h; exact UScalar.eq_of_val_eq h
  simp [substream.timeout_length.TimeoutLength.is_singular, one]

end StreamDomain.Proofs
