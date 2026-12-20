-- SPDX-License-Identifier: Apache-2.0
import Cohesion.Funs

open Aeneas Aeneas.Std Result

namespace cohesion_domain

private theorem val_le_of_not_gt {x y : U32} (h : ¬ x > y) : x.val ≤ y.val :=
  Nat.not_lt.mp fun lt => h ((UScalar.lt_equiv y x).mpr lt)

private theorem val_le_of_not_lt {x y : U32} (h : ¬ x < y) : y.val ≤ x.val :=
  Nat.not_lt.mp fun lt => h ((UScalar.lt_equiv x y).mpr lt)

private theorem val_lt_of_not_le {x y : U32} (h : ¬ x ≤ y) : y.val < x.val :=
  Nat.not_le.mp fun le => h ((UScalar.le_equiv x y).mpr le)

private theorem not_gt_of_val_le {x y : U32} (h : x.val ≤ y.val) : ¬ x > y :=
  fun gt => Nat.not_lt.mpr h ((UScalar.lt_equiv y x).mp gt)

private theorem not_le_of_val_lt {x y : U32} (h : y.val < x.val) : ¬ x ≤ y :=
  fun le => Nat.not_le.mpr h ((UScalar.le_equiv x y).mp le)

private theorem not_lt_of_val_le {x y : U32} (h : x.val ≤ y.val) : ¬ y < x :=
  fun lt => Nat.not_lt.mpr h ((UScalar.lt_equiv y x).mp lt)

private theorem not_lt_self (x : U32) : ¬ x < x :=
  fun lt => Nat.lt_irrefl x.val ((UScalar.lt_equiv x x).mp lt)

/-- A row the base lock does not have is rejected, whatever the directory holds. -/
theorem new_row (n l cap : U32) (a : Bool) :
    judge ⟨n, l, none, some cap, a⟩ = ok Verdict.NewRow := by
  simp only [judge]

/-- A row above the base row is rejected, whatever the directory holds. -/
theorem raised_row (n l base cap : U32) (a : Bool) (h : cap > base) :
    judge ⟨n, l, some base, some cap, a⟩ = ok Verdict.RaisedRow := by
  simp only [judge, if_pos h]

theorem overflow (n l : U32) (b : Option U32) (a : Bool) (h : n > l) :
    judge ⟨n, l, b, none, a⟩ = ok Verdict.Overflow := by
  simp only [judge, if_pos h]

theorem stale (n l base cap : U32) (a : Bool) (kept : ¬ cap > base) (h : n ≤ l) :
    judge ⟨n, l, some base, some cap, a⟩ = ok Verdict.Stale := by
  simp only [judge, if_neg kept, if_pos h]

/-- A locked directory over its limit rejects a leaf the base directory did not have. -/
theorem closed_dir_addition (n l base cap : U32) (a : Bool) (kept : ¬ cap > base) (over : ¬ n ≤ l)
    (added : a = true) :
    judge ⟨n, l, some base, some cap, a⟩ = ok Verdict.ClosedDirAddition := by
  simp only [judge, if_neg kept, if_neg over, if_pos added]

theorem clean_unlocked (n l : U32) (b : Option U32) (a : Bool) (h : n.val ≤ l.val) :
    judge ⟨n, l, b, none, a⟩ = ok Verdict.Clean := by
  simp only [judge, if_neg (not_gt_of_val_le h)]

theorem clean_exact (n l base : U32) (over : l.val < n.val) (within : n.val ≤ base.val) :
    judge ⟨n, l, some base, some n, false⟩ = ok Verdict.Clean := by
  have kept : ¬ n > base := not_gt_of_val_le within
  have locked : ¬ n ≤ l := not_le_of_val_lt over
  have closed : ¬ (false = true) := fun h => Bool.noConfusion h
  simp only [judge, if_neg kept, if_neg locked, if_neg closed, if_neg (not_lt_self n)]

theorem growth (n l base cap : U32) (a : Bool) (kept : ¬ cap > base) (over : ¬ n ≤ l)
    (closed : ¬ a = true) (h : n > cap) :
    judge ⟨n, l, some base, some cap, a⟩ = ok Verdict.Growth := by
  simp only [judge, if_neg kept, if_neg over, if_neg closed, if_pos h]

theorem tighten (n l base cap : U32) (a : Bool) (kept : ¬ cap > base) (over : ¬ n ≤ l)
    (closed : ¬ a = true) (within : ¬ n > cap) (h : n < cap) :
    judge ⟨n, l, some base, some cap, a⟩ = ok Verdict.Tighten := by
  simp only [judge, if_neg kept, if_neg over, if_neg closed, if_neg within, if_pos h]

/-- Safety: `Clean` means an unlocked metric within its limit, or an exact row over the limit
that is no larger than the base row, in a directory that gained no leaf. -/
theorem clean_sound (f : DirFacts) (h : judge f = ok Verdict.Clean) :
    (f.cand_cap = none ∧ f.count.val ≤ f.limit.val) ∨
    (∃ cap base, f.cand_cap = some cap ∧ f.base_cap = some base ∧ f.limit.val < f.count.val ∧
      f.count.val = cap.val ∧ cap.val ≤ base.val ∧ f.added_leaf = false) := by
  obtain ⟨n, l, b, c, a⟩ := f
  cases c with
  | none =>
    by_cases over : n > l
    · rw [overflow n l b a over] at h
      cases Result.ok_injective h
    · exact Or.inl ⟨rfl, val_le_of_not_gt over⟩
  | some cap =>
    cases b with
    | none =>
      rw [new_row n l cap a] at h
      cases Result.ok_injective h
    | some base =>
      by_cases raised : cap > base
      · rw [raised_row n l base cap a raised] at h
        cases Result.ok_injective h
      by_cases bounded : n ≤ l
      · rw [stale n l base cap a raised bounded] at h
        cases Result.ok_injective h
      by_cases added : a = true
      · rw [closed_dir_addition n l base cap a raised bounded added] at h
        cases Result.ok_injective h
      by_cases grown : n > cap
      · rw [growth n l base cap a raised bounded added grown] at h
        cases Result.ok_injective h
      by_cases loose : n < cap
      · rw [tighten n l base cap a raised bounded added grown loose] at h
        cases Result.ok_injective h
      have unchanged : a = false := by
        cases a with
        | false => rfl
        | true => exact absurd rfl added
      exact Or.inr ⟨cap, base, rfl, rfl, val_lt_of_not_le bounded,
        Nat.le_antisymm (val_le_of_not_gt grown) (val_le_of_not_lt loose),
        val_le_of_not_gt raised, unchanged⟩

/-- Debt never grows: a `Clean` row is no larger than the base row. -/
theorem clean_debt (f : DirFacts) (h : judge f = ok Verdict.Clean) (cap : U32)
    (row : f.cand_cap = some cap) : ∃ base, f.base_cap = some base ∧ cap.val ≤ base.val := by
  rcases clean_sound f h with ⟨unlocked, _⟩ | ⟨cap', base, locked, based, _, _, le, _⟩
  · rw [row] at unlocked
    cases unlocked
  · rw [row] at locked
    cases locked
    exact ⟨base, based, le⟩

/-- A locked directory never passes with a leaf the base directory did not have. -/
theorem clean_closed (f : DirFacts) (h : judge f = ok Verdict.Clean) (cap : U32)
    (row : f.cand_cap = some cap) : f.added_leaf = false := by
  rcases clean_sound f h with ⟨unlocked, _⟩ | ⟨_, _, _, _, _, _, _, closed⟩
  · rw [row] at unlocked
    cases unlocked
  · exact closed

theorem track_missing (f l : U32) (c : Bool) :
    track none f l c = ok Tracking.Missing := by
  simp only [track]

theorem track_below (id f l : U32) (c : Bool) (h : id < f) :
    track (some id) f l c = ok Tracking.Outside := by
  simp only [track, if_pos h]

theorem track_above (id f l : U32) (c : Bool) (from_first : ¬ id < f) (h : id > l) :
    track (some id) f l c = ok Tracking.Outside := by
  simp only [track, if_neg from_first, if_pos h]

theorem track_closed (id f l : U32) (c : Bool) (from_first : ¬ id < f) (to_last : ¬ id > l)
    (h : c = true) :
    track (some id) f l c = ok Tracking.Closed := by
  simp only [track, if_neg from_first, if_neg to_last, if_pos h]

theorem track_open (id f l : U32) (lo : f.val ≤ id.val) (hi : id.val ≤ l.val) :
    track (some id) f l false = ok Tracking.Open := by
  have still_open : ¬ (false = true) := fun h => Bool.noConfusion h
  simp only [track, if_neg (not_lt_of_val_le lo), if_neg (not_gt_of_val_le hi), if_neg still_open]

/-- Safety: a row passes only when it names an issue in `f..=l` that is open. -/
theorem track_open_sound (i : Option U32) (f l : U32) (c : Bool) (h : track i f l c = ok Tracking.Open) :
    ∃ id, i = some id ∧ f.val ≤ id.val ∧ id.val ≤ l.val ∧ c = false := by
  cases i with
  | none =>
    rw [track_missing f l c] at h
    cases Result.ok_injective h
  | some id =>
    by_cases below : id < f
    · rw [track_below id f l c below] at h
      cases Result.ok_injective h
    by_cases above : id > l
    · rw [track_above id f l c below above] at h
      cases Result.ok_injective h
    cases c with
    | true =>
      rw [track_closed id f l true below above rfl] at h
      cases Result.ok_injective h
    | false =>
      exact ⟨id, rfl, val_le_of_not_gt below, val_le_of_not_gt above, rfl⟩

/-- The lock-issues gate: each row, as its named issue and whether that issue is closed,
judged against the burn-down issues. -/
def gate_passes (rows : List (Option U32 × Bool)) : Prop :=
  ∀ row ∈ rows, track row.1 FIRST_BURN_DOWN LAST_BURN_DOWN row.2 = ok Tracking.Open

/-- The gate passes only when every row names an open burn-down issue. -/
theorem gate_sound (rows : List (Option U32 × Bool)) (h : gate_passes rows) :
    ∀ row ∈ rows, ∃ id, row.1 = some id ∧ FIRST_BURN_DOWN.val ≤ id.val ∧
      id.val ≤ LAST_BURN_DOWN.val ∧ row.2 = false :=
  fun row mem => track_open_sound row.1 _ _ row.2 (h row mem)

/-- The gate passes when every row names an open burn-down issue. -/
theorem gate_complete (rows : List (Option U32 × Bool))
    (h : ∀ row ∈ rows, ∃ id, row.1 = some id ∧ FIRST_BURN_DOWN.val ≤ id.val ∧
      id.val ≤ LAST_BURN_DOWN.val ∧ row.2 = false) :
    gate_passes rows := by
  intro row mem
  rcases row with ⟨issue, closed⟩
  obtain ⟨id, named, lo, hi, still_open⟩ := h (issue, closed) mem
  have named' : issue = some id := named
  have still_open' : closed = false := still_open
  subst named'
  subst still_open'
  exact track_open id _ _ lo hi

/-- Without `--cohesion-baseline` the checker reads only the embedded lock, whatever the checkout holds (#1938). -/
theorem embedded_lock (checkoutLock : Bool) :
    lock_source false checkoutLock = ok LockSource.Embedded := by
  cases checkoutLock <;> rfl

/-- `--cohesion-baseline` is read only outside a checkout with its own lock, and refused inside one (#1938). -/
theorem external_lock_exact (explicit checkoutLock : Bool) :
    lock_source explicit checkoutLock = ok LockSource.External ↔
      explicit = true ∧ checkoutLock = false := by
  cases explicit <;> cases checkoutLock <;> simp [lock_source]

theorem refused_lock_exact (explicit checkoutLock : Bool) :
    lock_source explicit checkoutLock = ok LockSource.Refused ↔
      explicit = true ∧ checkoutLock = true := by
  cases explicit <;> cases checkoutLock <;> simp [lock_source]

theorem leaf_plain : is_leaf false false false false false = ok true := rfl

theorem test_not_leaf (r c m d : Bool) : is_leaf true r c m d = ok false := rfl

theorem target_root_not_leaf (c m d : Bool) : is_leaf false true c m d = ok false := rfl

/-- `src/lib.rs`, `src/main.rs` and `build.rs` of a package never count. -/
theorem crate_root_not_leaf (m d : Bool) : is_leaf false false true m d = ok false := rfl

theorem module_root_not_leaf (d : Bool) : is_leaf false false false true d = ok false := rfl

theorem mod_file_not_leaf : is_leaf false false false false true = ok false := rfl

/-- A file that is not a leaf even without its sibling directory is never a head. -/
theorem head_not_candidate (m : U32) : head_joins false m = ok false := rfl

/-- A head, leaf or module root, joins a group that has a member. -/
theorem head_joins_member (m : U32) (h : m > 0#u32) : head_joins true m = ok true := by
  simp [head_joins, h]

/-- A head alone forms no group. -/
theorem head_alone (m : U32) (h : ¬ m > 0#u32) : head_joins true m = ok false := by
  simp [head_joins, h]

/-- Safety: a head joins only as a candidate of a group with a member. -/
theorem head_joins_sound (c : Bool) (m : U32) (h : head_joins c m = ok true) : c = true ∧ m > 0#u32 := by
  cases c with
  | false =>
    rw [head_not_candidate m] at h
    cases Result.ok_injective h
  | true =>
    by_cases member : m > 0#u32
    · exact ⟨rfl, member⟩
    · rw [head_alone m member] at h
      cases Result.ok_injective h

end cohesion_domain
