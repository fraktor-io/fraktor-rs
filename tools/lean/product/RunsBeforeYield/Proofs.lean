/-
Proofs about `RunsBeforeYield`
(`crates/actor/kernel-domain/src/executor/runs_before_yield.rs`, #2298) against the Spec translated
from `crates/actor/adaptor-tokio/specs/impl/tokio_dispatcher_impl.qnt`:

| `.qnt` | theorem |
|---|---|
| `initial` | `a_new_worker_has_run_nothing` |
| `looked` and `ended` | `end_run_spec` |
| `yieldsInTime` | `a_new_worker_yields_in_time`, `end_run_keeps_yields_in_time` |
| `ended`, over all runs of a worker | `yields_after_each_multiple_of_the_setting` |
| `mutantFinishWithoutYield` | `a_full_count_never_goes_on` |

`end_run_spec` holds for every pair of `u32` values, also for those that no worker reaches. The
others hold for every setting above zero, which is all of `NonZeroU32`, 1 and `u32::MAX` included.
`a_setting_of_zero_yields_after_every_run` covers the one value that the worker never passes.
-/
import RunsBeforeYield.Funs
import RunsBeforeYield.Spec

namespace RunsBeforeYield.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain RunsBeforeYield.Spec

abbrev Runs := executor.runs_before_yield.RunsBeforeYield

private theorem u32_saturating_add_val (x y : U32) :
    (core.num.U32.saturating_add x y).val = min U32.max (x.val + y.val) := by
  have hm : UScalar.max UScalarTy.U32 = U32.max := by simp [U32.max_eq]
  have hb : U32.max < 2 ^ 32 := by simp [U32.max_eq]
  simp only [UScalar.val, core.num.U32.saturating_add, UScalar.saturating_add, BitVec.toNat_ofNat]
  rw [hm]
  exact Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (Nat.min_le_left _ _) hb)

/- Informal: `new` starts the count at zero and keeps the setting. -/
theorem a_new_worker_has_run_nothing (perYield : U32) :
    executor.runs_before_yield.RunsBeforeYield.new perYield ⦃ s =>
      s.runs.val = 0 ∧ s.runs_per_yield = perYield ⦄ := by
  simp [executor.runs_before_yield.RunsBeforeYield.new]

/- Informal: a sum that saturates is `u32::MAX`, which no setting exceeds, so the comparison has the
same result as the one with the exact sum. -/
theorem end_run_spec (s : Runs) :
    executor.runs_before_yield.RunsBeforeYield.end_run s ⦃ yields after =>
      EndsRun s.runs.val s.runs_per_yield.val after.runs.val yields ∧
        after.runs_per_yield = s.runs_per_yield ⦄ := by
  unfold executor.runs_before_yield.RunsBeforeYield.end_run EndsRun
  have hadd := u32_saturating_add_val s.runs 1#u32
  have hmax : s.runs_per_yield.val ≤ U32.max := by scalar_tac
  simp only [lift, bind_ok]
  split
  · have hlt : s.runs.val + 1 < s.runs_per_yield.val := by scalar_tac
    simp only [WP.spec_ok, hlt, ite_true]
    refine ⟨⟨?_, rfl⟩, rfl⟩
    scalar_tac
  · have hge : ¬ s.runs.val + 1 < s.runs_per_yield.val := by scalar_tac
    simp [hge]

/- Informal: zero runs are fewer than any setting above zero. -/
theorem a_new_worker_yields_in_time (perYield : U32) (hset : 0 < perYield.val) :
    executor.runs_before_yield.RunsBeforeYield.new perYield ⦃ s =>
      YieldsInTime s.runs.val s.runs_per_yield.val ⦄ := by
  apply WP.spec_mono (a_new_worker_has_run_nothing perYield)
  rintro s ⟨hruns, hkeeps⟩
  unfold YieldsInTime
  rw [hruns, hkeeps]
  scalar_tac

/- Informal: the count goes on only below the setting, and is zero otherwise. -/
theorem end_run_keeps_yields_in_time (s : Runs) (hset : 0 < s.runs_per_yield.val) :
    executor.runs_before_yield.RunsBeforeYield.end_run s ⦃ _ after =>
      YieldsInTime after.runs.val after.runs_per_yield.val ⦄ := by
  apply WP.spec_mono (end_run_spec s)
  rintro ⟨yields, after⟩ ⟨hends, hkeeps⟩
  unfold EndsRun at hends
  change after.runs.val + 1 ≤ after.runs_per_yield.val
  rw [hkeeps]
  split at hends <;> scalar_tac

/- Informal: a count that has reached the setting is not below it, so the worker yields. -/
theorem a_full_count_never_goes_on (s : Runs) (hfull : s.runs_per_yield.val ≤ s.runs.val + 1) :
    executor.runs_before_yield.RunsBeforeYield.end_run s ⦃ yields _ => yields = true ⦄ := by
  apply WP.spec_mono (end_run_spec s)
  rintro ⟨yields, after⟩ ⟨hends, _⟩
  unfold EndsRun at hends
  split at hends
  · scalar_tac
  · exact hends.2

/- Informal: nothing plus one is not below zero. -/
theorem a_setting_of_zero_yields_after_every_run (s : Runs) (hzero : s.runs_per_yield.val = 0) :
    executor.runs_before_yield.RunsBeforeYield.end_run s ⦃ yields _ => yields = true ⦄ :=
  a_full_count_never_goes_on s (by scalar_tac)

/-- A worker after its run number `k + 1`, and whether it yields then. -/
def afterRun (perYield : U32) : Nat → Result (Bool × Runs)
  | 0 => do
    let s ← executor.runs_before_yield.RunsBeforeYield.new perYield
    executor.runs_before_yield.RunsBeforeYield.end_run s
  | k + 1 => do
    let (_, s) ← afterRun perYield k
    executor.runs_before_yield.RunsBeforeYield.end_run s

/- Informal: with `runs = j % n`, the next count is `j % n + 1` below `n`, which is `(j + 1) % n`;
and at `n` it is zero, exactly when `n` divides `j + 1`. -/
private theorem ends_run_mod (n j after : Nat) (yields : Bool) (hn : 0 < n)
    (h : EndsRun (j % n) n after yields) :
    after = (j + 1) % n ∧ YieldsAfterRun n (j + 1) yields := by
  have hmod : (j + 1) % n = (j % n + 1) % n := by rw [Nat.mod_add_mod]
  have hlt := Nat.mod_lt j hn
  unfold EndsRun at h
  unfold YieldsAfterRun
  rw [Nat.dvd_iff_mod_eq_zero, hmod]
  split at h
  · rename_i hbelow
    rw [Nat.mod_eq_of_lt hbelow]
    exact ⟨h.1, by simp [h.2]⟩
  · have hfull : j % n + 1 = n := by scalar_tac
    rw [hfull, Nat.mod_self]
    exact ⟨h.1, by simp [h.2]⟩

/- Informal: by induction the count after `k` runs is `k % n`, for as many runs as there are. -/
private theorem after_run_spec (perYield : U32) (hset : 0 < perYield.val) (k : Nat) :
    afterRun perYield k ⦃ yields s =>
      (s.runs.val = (k + 1) % perYield.val ∧ YieldsAfterRun perYield.val (k + 1) yields) ∧
        s.runs_per_yield = perYield ⦄ := by
  induction k with
  | zero =>
    unfold afterRun
    apply WP.spec_bind (a_new_worker_has_run_nothing perYield)
    rintro s ⟨hruns, hkeeps⟩
    apply WP.spec_mono (end_run_spec s)
    rintro ⟨yields, after⟩ ⟨hends, hafter⟩
    rw [hruns, hkeeps] at hends
    exact ⟨ends_run_mod perYield.val 0 _ _ hset (by simpa using hends), hafter.trans hkeeps⟩
  | succ k ih =>
    unfold afterRun
    apply WP.spec_bind ih
    rintro ⟨_, s⟩ ⟨⟨hruns, _⟩, hkeeps⟩
    apply WP.spec_mono (end_run_spec s)
    rintro ⟨yields, after⟩ ⟨hends, hafter⟩
    rw [hruns, hkeeps] at hends
    exact ⟨ends_run_mod perYield.val (k + 1) _ _ hset hends, hafter.trans hkeeps⟩

/- Informal: the second part of the induction. So the other tasks wait for `perYield` runs at most,
and the worker does not yield sooner either. -/
theorem yields_after_each_multiple_of_the_setting (perYield : U32) (hset : 0 < perYield.val)
    (k : Nat) :
    afterRun perYield k ⦃ yields _ => YieldsAfterRun perYield.val (k + 1) yields ⦄ := by
  apply WP.spec_mono (after_run_spec perYield hset k)
  rintro ⟨yields, s⟩ h
  exact h.1.2

end RunsBeforeYield.Proofs
