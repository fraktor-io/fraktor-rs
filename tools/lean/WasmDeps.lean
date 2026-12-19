-- SPDX-License-Identifier: Apache-2.0
import WasmDeps.Funs

open Aeneas Aeneas.Std Result
namespace wasm_deps_domain

/-- The bytes of `b` appear in `a` from position `pos` on. -/
def OccursAt (a : List U8) (pos : Nat) (b : List U8) : Prop :=
  ∀ k < b.length, a[pos + k]? = b[k]?

theorem same_at_loop_spec (a b : Slice U8) (pos j : Usize)
    (hfit : pos.val + b.length ≤ a.length) (hj : j.val ≤ b.length)
    (hpre : ∀ k < j.val, a.val[pos.val + k]? = b.val[k]?) :
    same_at_loop a pos b j ⦃ r => (r = true ↔ OccursAt a.val pos.val b.val) ⦄ := by
  unfold same_at_loop
  refine loop.spec_decr_nat
    (fun j : Usize => b.length - j.val)
    (fun j => j.val ≤ b.length ∧ ∀ k < j.val, a.val[pos.val + k]? = b.val[k]?)
    _ _ _ ?_ ⟨hj, hpre⟩
  rintro j ⟨hj, hpre⟩
  unfold same_at_loop.body
  dsimp only
  split
  · rename_i hlt
    step as ⟨i1, hi1⟩
    step as ⟨x, hx⟩
    step as ⟨y, hy⟩
    split
    · rename_i hne
      simp only [WP.spec_ok, Bool.false_eq_true, false_iff, OccursAt]
      intro hall
      have h := hall j.val (by scalar_tac)
      have hxa : a.val[pos.val + j.val]? = some x := by
        rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hx, hi1]
      have hyb : b.val[j.val]? = some y := by
        rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hy]
      rw [hxa, hyb] at h
      simp at h
      simp [h] at hne
    · rename_i heq
      step as ⟨j1, hj1⟩
      refine ⟨by scalar_tac, fun k hk => ?_, by scalar_tac⟩
      rcases Nat.lt_or_ge k j.val with hk' | hk'
      · exact hpre k hk'
      · have hkj : k = j.val := by scalar_tac
        subst hkj
        have hxy : x = y := UScalar.eq_of_val_eq (by simpa using heq)
        have hxa : a.val[pos.val + j.val]? = some x := by
          rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hx, hi1]
        have hyb : b.val[j.val]? = some y := by
          rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hy]
        rw [hxa, hyb, hxy]
  · rename_i hge
    simp only [WP.spec_ok, true_iff, OccursAt]
    intro k hk
    exact hpre k (by scalar_tac)

theorem same_at_spec (a b : Slice U8) (pos : Usize) (hfit : pos.val + b.length ≤ a.length) :
    same_at a pos b ⦃ r => (r = true ↔ OccursAt a.val pos.val b.val) ⦄ := by
  unfold same_at
  exact same_at_loop_spec a b pos 0#usize hfit (by simp) (by intro k hk; simp at hk)

/-- `a` and `b` hold the same bytes. -/
theorem same_spec (a b : Slice U8) : same a b ⦃ r => (r = true ↔ a.val = b.val) ⦄ := by
  unfold same
  dsimp only
  split
  · rename_i hlen
    have hl : a.length = b.length := by scalar_tac
    refine WP.spec_mono (same_at_spec a b 0#usize (by simp; scalar_tac)) ?_
    intro r hr
    rw [hr]
    unfold OccursAt
    constructor
    · intro h
      apply List.ext_getElem?
      intro k
      by_cases hk : k < b.length
      · simpa using h k hk
      · rw [List.getElem?_eq_none (by scalar_tac), List.getElem?_eq_none (by scalar_tac)]
    · intro h k _
      simp [h]
  · rename_i hlen
    simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
    intro h
    apply hlen
    have : a.length = b.length := by simp [Slice.length, h]
    scalar_tac

/-- The name ends in `.rlib`. -/
def Rlib (nm : List U8) : Prop :=
  5 ≤ nm.length ∧ OccursAt nm (nm.length - 5) [46#u8, 114#u8, 108#u8, 105#u8, 98#u8]

theorem rlib_spec (nm : Slice U8) : rlib nm ⦃ r => (r = true ↔ Rlib nm.val) ⦄ := by
  unfold rlib
  dsimp only
  split
  · rename_i hge
    step as ⟨i2, hi2⟩
    step as ⟨s, hs⟩
    have hsv : s.val = [46#u8, 114#u8, 108#u8, 105#u8, 98#u8] := by
      simp [hs, Array.to_slice, Array.make]
    have hsl : s.length = 5 := by simp [Slice.length, hsv]
    refine WP.spec_mono (same_at_spec nm s i2 (by scalar_tac)) ?_
    intro r hr
    rw [hr, hsv, hi2]
    unfold Rlib
    constructor
    · intro h; exact ⟨by scalar_tac, by simpa [Slice.length] using h⟩
    · intro h; simpa [Slice.length] using h.2
  · rename_i hlt
    simp only [WP.spec_ok, Bool.false_eq_true, false_iff, Rlib, not_and]
    intro h
    scalar_tac

/-- `path` has `/target/` as a component starting at byte `s`. -/
def TargetAt (path target : List U8) (s : Nat) : Prop :=
  s + target.length + 2 ≤ path.length ∧ path[s]? = some 47#u8 ∧ OccursAt path (s + 1) target ∧
    path[s + 1 + target.length]? = some 47#u8

/-- `path` has `/target/` as a component somewhere. -/
def ForTarget (path target : List U8) : Prop := ∃ s, TargetAt path target s

theorem for_target_loop_spec (path target : Slice U8) (last start : Usize)
    (hlast : last.val + target.length + 2 = path.length) (hstart : start.val ≤ last.val + 1)
    (hpre : ∀ s < start.val, ¬ TargetAt path.val target.val s) :
    for_target_loop path target last start ⦃ r => (r = true ↔ ForTarget path.val target.val) ⦄ := by
  unfold for_target_loop
  refine loop.spec_decr_nat
    (fun s : Usize => last.val + 1 - s.val)
    (fun s => s.val ≤ last.val + 1 ∧ ∀ t < s.val, ¬ TargetAt path.val target.val t)
    _ _ _ ?_ ⟨hstart, hpre⟩
  rintro s ⟨hs, hpre⟩
  unfold for_target_loop.body
  dsimp only
  have hpath : path.val.length = path.length := rfl
  split
  · rename_i hle
    step as ⟨c, hc⟩
    have hcs : path.val[s.val]? = some c := by
      rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hc]
    split
    · rename_i hslash
      step as ⟨i1, hi1⟩
      step with same_at_spec path target i1 (by scalar_tac) as ⟨b, hb⟩
      split
      · rename_i hsame
        step as ⟨i3, hi3⟩
        step as ⟨d, hd⟩
        have hds : path.val[s.val + 1 + target.length]? = some d := by
          rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hd, hi3, hi1]
        split
        · rename_i hslash2
          simp only [WP.spec_ok, true_iff]
          refine ⟨s.val, by scalar_tac, by rw [hcs, hslash], ?_, by rw [hds, hslash2]⟩
          have := hb.mp hsame
          simpa [hi1] using this
        · rename_i hnot
          simp only [WP.spec_ok]
          refine ⟨by scalar_tac, fun t ht => ?_, by scalar_tac⟩
          rcases Nat.lt_or_ge t s.val with ht' | ht'
          · exact hpre t ht'
          · have hts : t = s.val := by scalar_tac
            subst hts
            rintro ⟨_, _, _, hend⟩
            rw [hds] at hend
            simp at hend
            exact hnot hend
      · rename_i hnotsame
        simp only [WP.spec_ok]
        refine ⟨by scalar_tac, fun t ht => ?_, by scalar_tac⟩
        rcases Nat.lt_or_ge t s.val with ht' | ht'
        · exact hpre t ht'
        · have hts : t = s.val := by scalar_tac
          subst hts
          rintro ⟨_, _, hocc, _⟩
          apply hnotsame
          apply hb.mpr
          simpa [hi1] using hocc
    · rename_i hnotslash
      step as ⟨s1, hs1⟩
      refine ⟨by scalar_tac, fun t ht => ?_, by scalar_tac⟩
      rcases Nat.lt_or_ge t s.val with ht' | ht'
      · exact hpre t ht'
      · have hts : t = s.val := by scalar_tac
        subst hts
        rintro ⟨_, hfirst, _, _⟩
        rw [hcs] at hfirst
        simp at hfirst
        exact hnotslash hfirst
  · rename_i hgt
    simp only [WP.spec_ok, Bool.false_eq_true, false_iff, ForTarget, not_exists]
    intro t ht
    by_cases htl : t < s.val
    · exact hpre t htl ht
    · have := ht.1
      scalar_tac

theorem for_target_spec (path target : Slice U8) :
    for_target path target ⦃ r => (r = true ↔ ForTarget path.val target.val) ⦄ := by
  unfold for_target
  dsimp only
  split
  · rename_i hlt
    simp only [WP.spec_ok, Bool.false_eq_true, false_iff, ForTarget, not_exists]
    intro t ht
    have := ht.1
    scalar_tac
  · rename_i hge
    step as ⟨i2, hi2⟩
    split
    · rename_i hlt
      simp only [WP.spec_ok, Bool.false_eq_true, false_iff, ForTarget, not_exists]
      intro t ht
      have := ht.1
      scalar_tac
    · rename_i hge2
      step as ⟨i5, hi5⟩
      step as ⟨last, hlast⟩
      exact for_target_loop_spec path target last 0#usize (by scalar_tac) (by simp)
        (by intro s hs; simp at hs)

/-- Only a `compiler-artifact` line's rlib built for the target is listed. -/
theorem listed_spec (compiler_artifact : Bool) (path target : Slice U8) :
    listed compiler_artifact path target ⦃ r =>
      (r = true ↔ compiler_artifact = true ∧ Rlib path.val ∧ ForTarget path.val target.val) ⦄ := by
  unfold listed
  split
  · rename_i hc
    step with rlib_spec path as ⟨b, hb⟩
    split
    · rename_i hr
      refine WP.spec_mono (for_target_spec path target) ?_
      intro r hr'
      rw [hr']
      simp [hc, hb.mp hr]
    · rename_i hr
      simp only [WP.spec_ok, Bool.false_eq_true, false_iff, not_and]
      intro _ hrl
      exact absurd (hb.mpr hrl) hr
  · rename_i hc
    simp [WP.spec_ok, hc]

/-- The directory at `i` is the first of its bytes. -/
def Keep (l : List (List U8)) (i : Nat) : Prop := ∀ j < i, l[j]? ≠ l[i]?

theorem first_loop_spec (dirs : Slice (alloc.vec.Vec U8)) (i j : Usize) (hi : i.val < dirs.length)
    (hj : j.val ≤ i.val) (hpre : ∀ k < j.val, (dirs.val.map (·.val))[k]? ≠ (dirs.val.map (·.val))[i.val]?) :
    first_loop dirs i j ⦃ r => (r = true ↔ Keep (dirs.val.map (·.val)) i.val) ⦄ := by
  unfold first_loop
  refine loop.spec_decr_nat
    (fun j : Usize => i.val - j.val)
    (fun j => j.val ≤ i.val ∧ ∀ k < j.val, (dirs.val.map (·.val))[k]? ≠ (dirs.val.map (·.val))[i.val]?)
    _ _ _ ?_ ⟨hj, hpre⟩
  rintro j ⟨hj, hpre⟩
  unfold first_loop.body
  dsimp only
  split
  · rename_i hlt
    step as ⟨v, hv⟩
    step as ⟨w, hw⟩
    step with same_spec as ⟨b, hb⟩
    have hvj : (dirs.val.map (·.val))[j.val]? = some v.val := by
      rw [List.getElem?_map, List.getElem?_eq_getElem (by scalar_tac)]; simp [hv]
    have hwi : (dirs.val.map (·.val))[i.val]? = some w.val := by
      rw [List.getElem?_map, List.getElem?_eq_getElem (by scalar_tac)]; simp [hw]
    split
    · rename_i hsame
      simp only [WP.spec_ok, Bool.false_eq_true, false_iff, Keep, not_forall]
      refine ⟨j.val, by scalar_tac, ?_⟩
      rw [hvj, hwi]
      simpa [alloc.vec.Vec.deref] using hb.mp hsame
    · rename_i hdiff
      step as ⟨j1, hj1⟩
      refine ⟨by scalar_tac, fun k hk => ?_, by scalar_tac⟩
      rcases Nat.lt_or_ge k j.val with hk' | hk'
      · exact hpre k hk'
      · have hkj : k = j.val := by scalar_tac
        subst hkj
        rw [hvj, hwi]
        intro h
        apply hdiff
        apply hb.mpr
        simpa [alloc.vec.Vec.deref] using h
  · rename_i hge
    simp only [WP.spec_ok, true_iff, Keep]
    intro k hk
    exact hpre k (by scalar_tac)

theorem first_spec (dirs : Slice (alloc.vec.Vec U8)) (i : Usize) (hi : i.val < dirs.length) :
    first dirs i ⦃ r => (r = true ↔ Keep (dirs.val.map (·.val)) i.val) ⦄ := by
  unfold first
  exact first_loop_spec dirs i 0#usize hi (by simp) (by intro k hk; simp at hk)

/-- No two printed directories hold the same bytes. -/
theorem kept_distinct (l : List (List U8)) (i j : Nat) (hij : i < j) (hj : Keep l j) :
    l[i]? ≠ l[j]? :=
  hj i hij

/-- No directory is lost: every one has a printed directory with its bytes, at or before it. -/
theorem kept_covers (l : List (List U8)) (i : Nat) :
    ∃ j ≤ i, Keep l j ∧ l[j]? = l[i]? := by
  classical
  have hex : ∃ j, l[j]? = l[i]? := ⟨i, rfl⟩
  refine ⟨Nat.find hex, Nat.find_le rfl, fun k hk heq => ?_, Nat.find_spec hex⟩
  exact Nat.find_min hex hk (heq.trans (Nat.find_spec hex))

/-- The listing passes exactly when it names a directory. -/
theorem outcome_listed_iff (any : Bool) : outcome any = ok Outcome.Listed ↔ any = true := by
  cases any <;> simp [outcome]

end wasm_deps_domain
