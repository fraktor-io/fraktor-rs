import HeavyQueueGuard
/-
Proofs about `UtcTimeOfDay::from_epoch_millis`
(`crates/fraktor-actor-kernel-domain/src/event/utc_time_of_day.rs`, Issue #1219):
- never panics or overflows for any `i64`
- refines `UtcTimeOfDay.Spec.fromEpochMillis`
- reconstructs `Int.tmod timestamp 86400000`
- satisfies exact range bounds for non-negative and negative timestamps
-/
import RestartHistory.Funs
import UtcTimeOfDay.Spec

namespace UtcTimeOfDay.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

abbrev RustParts := event.utc_time_of_day.UtcTimeOfDay

/-- Abstraction from Rust `UtcTimeOfDay` to `UtcTimeOfDay.Spec.Parts`. -/
def absParts (p : RustParts) : UtcTimeOfDay.Spec.Parts :=
  { hours := p.hours.val
    minutes := p.minutes.val
    seconds := p.seconds.val
    millis := p.millis.val }

private theorem tdiv_nonneg_parts (n : Int) (hn : 0 ≤ n) :
    let tod := n.tmod 86400000
    (tod.tdiv 3600000) * 3600000 + ((tod.tdiv 60000).tmod 60) * 60000 +
      ((tod.tdiv 1000).tmod 60) * 1000 + (tod.tmod 1000) = tod ∧
    0 ≤ tod.tdiv 3600000 ∧ tod.tdiv 3600000 < 24 ∧
    0 ≤ (tod.tdiv 60000).tmod 60 ∧ (tod.tdiv 60000).tmod 60 < 60 ∧
    0 ≤ (tod.tdiv 1000).tmod 60 ∧ (tod.tdiv 1000).tmod 60 < 60 ∧
    0 ≤ tod.tmod 1000 ∧ tod.tmod 1000 < 1000 := by
  intro tod
  have htod_eq : tod = n % 86400000 := Int.tmod_eq_emod_of_nonneg hn
  have htod_nn : 0 ≤ tod := by omega
  have htod_lt : tod < 86400000 := by omega
  have h1 : tod.tdiv 3600000 = tod / 3600000 := Int.tdiv_eq_ediv_of_nonneg htod_nn
  have h2 : tod.tdiv 60000 = tod / 60000 := Int.tdiv_eq_ediv_of_nonneg htod_nn
  have h3 : tod.tdiv 1000 = tod / 1000 := Int.tdiv_eq_ediv_of_nonneg htod_nn
  have h4 : (tod.tdiv 60000).tmod 60 = (tod / 60000) % 60 := by
    rw [h2]; exact Int.tmod_eq_emod_of_nonneg (by omega)
  have h5 : (tod.tdiv 1000).tmod 60 = (tod / 1000) % 60 := by
    rw [h3]; exact Int.tmod_eq_emod_of_nonneg (by omega)
  have h6 : tod.tmod 1000 = tod % 1000 := Int.tmod_eq_emod_of_nonneg htod_nn
  rw [h1, h4, h5, h6]
  omega

private theorem tdiv_neg_parts (n : Int) (hn : n < 0) :
    ((n.tmod 86400000).tdiv 3600000) * 3600000 + (((n.tmod 86400000).tdiv 60000).tmod 60) * 60000 +
      (((n.tmod 86400000).tdiv 1000).tmod 60) * 1000 + ((n.tmod 86400000).tmod 1000) = n.tmod 86400000 ∧
    -23 ≤ (n.tmod 86400000).tdiv 3600000 ∧ (n.tmod 86400000).tdiv 3600000 ≤ 0 ∧
    -59 ≤ ((n.tmod 86400000).tdiv 60000).tmod 60 ∧ ((n.tmod 86400000).tdiv 60000).tmod 60 ≤ 0 ∧
    -59 ≤ ((n.tmod 86400000).tdiv 1000).tmod 60 ∧ ((n.tmod 86400000).tdiv 1000).tmod 60 ≤ 0 ∧
    -999 ≤ (n.tmod 86400000).tmod 1000 ∧ (n.tmod 86400000).tmod 1000 ≤ 0 := by
  have hpos := tdiv_nonneg_parts (-n) (by omega)
  dsimp only at hpos
  set m := (-n).tmod 86400000
  have htod : n.tmod 86400000 = -m := by
    change n.tmod 86400000 = -((-n).tmod 86400000)
    rw [Int.neg_tmod, Int.neg_neg]
  rw [htod, Int.neg_tdiv, Int.neg_tdiv, Int.neg_tdiv, Int.neg_tmod, Int.neg_tmod, Int.neg_tmod]
  omega

/- Informal: step through each `I64.rem` / `I64.div` with positive non-zero divisors;
since no divisor is `0` or `-1`, every step succeeds without overflow and matches `Int.tmod`/`Int.tdiv`. -/
theorem from_epoch_millis_refines (ts : Std.I64) :
    event.utc_time_of_day.UtcTimeOfDay.from_epoch_millis ts ⦃ p =>
      absParts p = UtcTimeOfDay.Spec.fromEpochMillis ts.val ⦄ := by
  unfold event.utc_time_of_day.UtcTimeOfDay.from_epoch_millis
  step*
  simp [absParts, UtcTimeOfDay.Spec.fromEpochMillis, *]

/- Informal: split on `0 ≤ ts.val` vs `ts.val < 0` and apply `tdiv_nonneg_parts` / `tdiv_neg_parts`. -/
theorem from_epoch_millis_reconstructs (ts : Std.I64) :
    event.utc_time_of_day.UtcTimeOfDay.from_epoch_millis ts ⦃ p =>
      p.hours.val * 3600000 + p.minutes.val * 60000 + p.seconds.val * 1000 + p.millis.val =
        Int.tmod ts.val 86400000 ⦄ := by
  have hspec := from_epoch_millis_refines ts
  refine WP.spec_mono hspec (fun p href => ?_)
  have h1 : p.hours.val = Int.tdiv (Int.tmod ts.val 86400000) 3600000 := congrArg UtcTimeOfDay.Spec.Parts.hours href
  have h2 : p.minutes.val = Int.tmod (Int.tdiv (Int.tmod ts.val 86400000) 60000) 60 := congrArg UtcTimeOfDay.Spec.Parts.minutes href
  have h3 : p.seconds.val = Int.tmod (Int.tdiv (Int.tmod ts.val 86400000) 1000) 60 := congrArg UtcTimeOfDay.Spec.Parts.seconds href
  have h4 : p.millis.val = Int.tmod (Int.tmod ts.val 86400000) 1000 := congrArg UtcTimeOfDay.Spec.Parts.millis href
  rw [h1, h2, h3, h4]
  by_cases h : 0 ≤ ts.val
  · exact (tdiv_nonneg_parts ts.val h).1
  · exact (tdiv_neg_parts ts.val (by omega)).1

/- Informal: for `0 ≤ ts.val`, apply `tdiv_nonneg_parts` to obtain the exact UTC range bounds. -/
theorem from_epoch_millis_nonneg_bounds (ts : Std.I64) (hts : 0 ≤ ts.val) :
    event.utc_time_of_day.UtcTimeOfDay.from_epoch_millis ts ⦃ p =>
      0 ≤ p.hours.val ∧ p.hours.val < 24 ∧
      0 ≤ p.minutes.val ∧ p.minutes.val < 60 ∧
      0 ≤ p.seconds.val ∧ p.seconds.val < 60 ∧
      0 ≤ p.millis.val ∧ p.millis.val < 1000 ⦄ := by
  have hspec := from_epoch_millis_refines ts
  refine WP.spec_mono hspec (fun p href => ?_)
  have h1 : p.hours.val = Int.tdiv (Int.tmod ts.val 86400000) 3600000 := congrArg UtcTimeOfDay.Spec.Parts.hours href
  have h2 : p.minutes.val = Int.tmod (Int.tdiv (Int.tmod ts.val 86400000) 60000) 60 := congrArg UtcTimeOfDay.Spec.Parts.minutes href
  have h3 : p.seconds.val = Int.tmod (Int.tdiv (Int.tmod ts.val 86400000) 1000) 60 := congrArg UtcTimeOfDay.Spec.Parts.seconds href
  have h4 : p.millis.val = Int.tmod (Int.tmod ts.val 86400000) 1000 := congrArg UtcTimeOfDay.Spec.Parts.millis href
  rw [h1, h2, h3, h4]
  exact (tdiv_nonneg_parts ts.val hts).2

/- Informal: for `ts.val < 0`, apply `tdiv_neg_parts` to obtain the exact signed UTC range bounds. -/
theorem from_epoch_millis_neg_bounds (ts : Std.I64) (hts : ts.val < 0) :
    event.utc_time_of_day.UtcTimeOfDay.from_epoch_millis ts ⦃ p =>
      -23 ≤ p.hours.val ∧ p.hours.val ≤ 0 ∧
      -59 ≤ p.minutes.val ∧ p.minutes.val ≤ 0 ∧
      -59 ≤ p.seconds.val ∧ p.seconds.val ≤ 0 ∧
      -999 ≤ p.millis.val ∧ p.millis.val ≤ 0 ⦄ := by
  have hspec := from_epoch_millis_refines ts
  refine WP.spec_mono hspec (fun p href => ?_)
  have h1 : p.hours.val = Int.tdiv (Int.tmod ts.val 86400000) 3600000 := congrArg UtcTimeOfDay.Spec.Parts.hours href
  have h2 : p.minutes.val = Int.tmod (Int.tdiv (Int.tmod ts.val 86400000) 60000) 60 := congrArg UtcTimeOfDay.Spec.Parts.minutes href
  have h3 : p.seconds.val = Int.tmod (Int.tdiv (Int.tmod ts.val 86400000) 1000) 60 := congrArg UtcTimeOfDay.Spec.Parts.seconds href
  have h4 : p.millis.val = Int.tmod (Int.tmod ts.val 86400000) 1000 := congrArg UtcTimeOfDay.Spec.Parts.millis href
  rw [h1, h2, h3, h4]
  exact (tdiv_neg_parts ts.val hts).2

end UtcTimeOfDay.Proofs
