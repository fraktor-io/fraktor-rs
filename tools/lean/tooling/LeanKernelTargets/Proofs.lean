-- SPDX-License-Identifier: Apache-2.0
import LeanKernelTargets.Funs
import LeanKernelTargets.Spec

/-! The decisions of `tools/xtask/check-domain/src/lean_kernel_targets.rs` meet
`LeanKernelTargets.Spec` (#3844, #2164), for paths and baselines of every length. -/

namespace LeanKernelTargets.Proofs
open Aeneas Aeneas.Std Result check_domain.lean_kernel_targets LeanKernelTargets.Spec

/-! ### Kernel paths -/

private theorem ok_of {α : Type} {m : Result α} {p : α → Prop} (h : m ⦃ p ⦄) :
    ∃ value, m = ok value ∧ p value := by
  cases m <;> simp_all

open Classical in
private theorem is_kernel_crate_eq (parts : Slice PathPart) (start : Usize)
    (inside : start.val < parts.val.length) :
    is_kernel_crate parts start = ok (decide (IsKernelCrate parts.val start.val)) := by
  obtain ⟨left, subtracts, rest⟩ :=
    ok_of (Usize.sub_spec (x := Slice.len parts) (y := start) (by scalar_tac))
  simp only [is_kernel_crate, subtracts, bind_ok]
  by_cases long : left > 2#usize
  · have further : start.val + 2 < parts.val.length := by scalar_tac
    obtain ⟨first, reads, same⟩ := ok_of (Slice.index_usize_spec parts start inside)
    obtain ⟨next, adds, after⟩ := ok_of (Usize.add_spec (x := start) (y := 2#usize) (by scalar_tac))
    have after : next.val = start.val + 2 := by scalar_tac
    obtain ⟨third, reads', same'⟩ := ok_of (Slice.index_usize_spec parts next (by scalar_tac))
    have at_first : parts.val[start.val]? = some first := by
      simp [same, List.getElem?_eq_getElem inside]
    have at_third : parts.val[start.val + 2]? = some third := by
      simp [same', ← after, List.getElem?_eq_getElem (after ▸ further)]
    simp only [long, ite_true, reads, bind_ok, adds, reads', IsKernelCrate, at_first, at_third]
    cases first <;> cases third <;> simp
  · have short : parts.val.length ≤ start.val + 2 := by scalar_tac
    simp [long, IsKernelCrate, List.getElem?_eq_none short]

private theorem kernel_crate_loop_finds (parts : Slice PathPart) (start : Usize) :
    ∃ found, kernel_crate_loop parts start = ok found ∧
      (∀ place, found = some place → start.val ≤ place.val ∧ IsKernelCrate parts.val place.val ∧
        ∀ earlier, start.val ≤ earlier → earlier < place.val → ¬ IsKernelCrate parts.val earlier) ∧
      (found = none → ∀ later, start.val ≤ later → ¬ IsKernelCrate parts.val later) := by
  unfold kernel_crate_loop
  by_cases more : start.val < parts.val.length
  · have inside : start < Slice.len parts := by scalar_tac
    simp only [inside, ite_true, is_kernel_crate_eq parts start more, bind_ok]
    by_cases here : IsKernelCrate parts.val start.val
    · refine ⟨some start, by simp [here], ?_, by simp⟩
      rintro place ⟨⟩
      exact ⟨le_rfl, here, fun earlier low high => absurd high (not_lt.mpr low)⟩
    · obtain ⟨next, adds, after⟩ :=
        ok_of (Usize.add_spec (x := start) (y := 1#usize) (by scalar_tac))
      have after : next.val = start.val + 1 := by scalar_tac
      obtain ⟨found, finds, first, nothing⟩ := kernel_crate_loop_finds parts next
      have skip : ∀ place, start.val ≤ place → (next.val ≤ place → ¬ IsKernelCrate parts.val place) →
          ¬ IsKernelCrate parts.val place := by
        intro place low later
        rcases Nat.eq_or_lt_of_le low with same | further
        · exact same ▸ here
        · exact later (by rw [after]; exact further)
      refine ⟨found, by simp [here, adds, finds], ?_, ?_⟩
      · intro place is_found
        obtain ⟨low, is_crate, none_before⟩ := first place is_found
        exact ⟨by scalar_tac, is_crate, fun earlier low high =>
          skip earlier low fun low => none_before earlier low high⟩
      · exact fun is_none later low => skip later low (nothing is_none later)
  · have outside : ¬ start < Slice.len parts := by scalar_tac
    refine ⟨none, by simp [outside], by simp, fun _ later low is_crate => ?_⟩
    have beyond : parts.val.length ≤ later := le_trans (not_lt.mp more) low
    simp [IsKernelCrate, List.getElem?_eq_none beyond] at is_crate
termination_by parts.val.length - start.val
decreasing_by scalar_tac

private theorem kernel_crate_finds (parts : Slice PathPart) :
    ∃ found, kernel_crate parts = ok found ∧
      (∀ place, found = some place → IsFirstKernelCrate parts.val place.val) ∧
      (found = none → ∀ start, ¬ IsKernelCrate parts.val start) := by
  obtain ⟨found, finds, first, nothing⟩ := kernel_crate_loop_finds parts 0#usize
  refine ⟨found, finds, fun place is_found => ?_, fun is_none start => nothing is_none start (by simp)⟩
  obtain ⟨-, is_crate, none_before⟩ := first place is_found
  exact ⟨is_crate, fun earlier => none_before earlier (by simp)⟩

/-- The place that is found is the first `crates/<group>/kernel` of the path. -/
theorem kernel_crate_iff (parts : Slice PathPart) (start : Usize) :
    kernel_crate parts = ok (some start) ↔ IsFirstKernelCrate parts.val start.val := by
  obtain ⟨found, finds, first, nothing⟩ := kernel_crate_finds parts
  rw [finds, ok.injEq]
  constructor
  · rintro ⟨⟩
    exact first start rfl
  · rintro ⟨is_crate, none_before⟩
    cases found with
    | none => exact absurd is_crate (nothing rfl start.val)
    | some place =>
      obtain ⟨place_is_crate, none_before_place⟩ := first place rfl
      have same : place.val = start.val := by
        rcases Nat.lt_trichotomy place.val start.val with low | same | high
        · exact absurd place_is_crate (none_before _ low)
        · exact same
        · exact absurd is_crate (none_before_place _ high)
      rw [UScalar.eq_of_val_eq same]

/-- Nothing is found exactly when the path leads through no kernel crate. -/
theorem no_kernel_crate_iff (parts : Slice PathPart) :
    kernel_crate parts = ok none ↔ ∀ start, ¬ IsKernelCrate parts.val start := by
  obtain ⟨found, finds, first, nothing⟩ := kernel_crate_finds parts
  rw [finds, ok.injEq]
  constructor
  · rintro ⟨⟩
    exact nothing rfl
  · intro no_crate
    cases found with
    | none => rfl
    | some place => exact absurd (first place rfl).1 (no_crate _)

/-- A path from the root of the repository is in a kernel crate exactly when it starts with
`crates/<group>/kernel`. -/
theorem in_kernel_iff (parts : Slice PathPart) :
    kernel_crate parts = ok (some 0#usize) ↔ IsKernelCrate parts.val 0 := by
  simp [kernel_crate_iff, IsFirstKernelCrate]

/-! ### Sources and lists -/

/-- A source passes exactly when its target names it and a list has it, or neither. -/
theorem source_passes_iff (named : Bool) (listed : Option BaselineList) :
    source_fault named listed = ok none ↔ (named = true ↔ listed ≠ none) := by
  cases named <;> cases listed <;> simp [source_fault]

/-- No target takes its Rust from a kernel crate unless a list has the source. -/
theorem unapproved_iff (named : Bool) (listed : Option BaselineList) :
    source_fault named listed = ok (some .Unapproved) ↔ named = true ∧ listed = none := by
  cases named <;> cases listed <;> simp [source_fault]

/-- A source is stale in the list that has it, as soon as the target no longer names it. -/
theorem stale_iff (named : Bool) (listed : Option BaselineList) (list : BaselineList) :
    source_fault named listed = ok (some (.Stale list)) ↔ named = false ∧ listed = some list := by
  cases named <;> cases listed <;> simp [source_fault]

/-! ### The base commit -/

/-- The debt grows exactly when it gets a source that is no rename. -/
theorem debt_growth_iff (list : BaselineList) (at_base : AtBase) (renamed : Bool) :
    row_change list at_base renamed = ok .DebtGrowth ↔
      list = .MigrationDebt ∧ at_base = .Unlisted ∧ renamed = false := by
  cases list <;> cases at_base <;> cases renamed <;> simp [row_change]

/-- A reviewer sees every new exception. Neither a rename nor a row in the debt hides it. -/
theorem needs_review_iff (list : BaselineList) (at_base : AtBase) (renamed : Bool) :
    row_change list at_base renamed = ok .NeedsReview ↔ list = .Exceptions ∧ at_base = .Unlisted := by
  cases list <;> cases at_base <;> cases renamed <;> simp [row_change]

/-- Every listed source gets a verdict. -/
theorem change_total (list : BaselineList) (at_base : AtBase) (renamed : Bool) :
    ∃ change, row_change list at_base renamed = ok change := by
  cases list <;> cases at_base <;> cases renamed <;> simp [row_change]

open Classical in
/-- When every source of the debt passes, the debt has at most as many sources as at the base. This
holds for every two lists of debt and for all renames between them. -/
theorem debt_never_grows {Target Path : Type} (base debt : Finset (Target × Path))
    (movedTo : Path → Option Path)
    (passes : ∀ source ∈ debt, row_change .MigrationDebt (atBase (some base) source)
      (decide (IsRenamed base debt movedTo source)) = ok .Accepted) :
    debt.card ≤ base.card := by
  have origin : ∀ source ∈ debt, ∃ old ∈ base,
      old = source ∨ (old ∉ debt ∧ old.1 = source.1 ∧ movedTo old.2 = some source.2) := by
    intro source listed
    have passed := passes source listed
    by_cases kept : source ∈ base
    · exact ⟨source, kept, .inl rfl⟩
    · by_cases renamed : IsRenamed base debt movedTo source
      · obtain ⟨old, moved, was_listed, has_left⟩ := renamed
        exact ⟨(source.1, old), was_listed, .inr ⟨has_left, rfl, moved⟩⟩
      · simp [atBase, kept, renamed, row_change] at passed
  choose! old in_base from_source using origin
  refine Finset.card_le_card_of_injOn old in_base fun first first_listed second second_listed same => ?_
  rcases from_source first first_listed with kept | ⟨left, target, moved⟩ <;>
    rcases from_source second second_listed with kept' | ⟨left', target', moved'⟩
  · rw [← kept, same, kept']
  · exact absurd (by rw [← same, kept]; exact first_listed) left'
  · exact absurd (by rw [same, kept']; exact second_listed) left
  · rw [same] at target moved
    exact Prod.ext (target.symm.trans target') (Option.some.inj (moved.symm.trans moved'))

/-! ### Renames -/

/-- A rename takes one file away and brings one, with the same content or with its crate. -/
theorem rename_iff (old new : History) (kinship : Kinship) :
    is_rename old new kinship = ok true ↔
      HasLeft old ∧ HasCome new ∧
        (kinship.same_content = true ∨ kinship.moved_with_crate = true) := by
  obtain ⟨old_base, old_tree⟩ := old
  obtain ⟨new_base, new_tree⟩ := new
  obtain ⟨same, moved⟩ := kinship
  cases old_base <;> cases old_tree <;> cases new_base <;> cases new_tree <;> cases same <;>
    simp [is_rename, HasLeft, HasCome]

/-- A copy is no rename: the old path still has something. -/
theorem copy_is_no_rename (old new : History) (kinship : Kinship) (stays : old.tree ≠ .Absent) :
    is_rename old new kinship = ok false := by
  obtain ⟨old_base, old_tree⟩ := old
  cases old_base <;> cases old_tree <;> simp_all [is_rename]

/-! ### Rows of the baseline -/

/-- A row can be used exactly when it meets every requirement. -/
theorem row_passes_iff (row : Row) : row_fault row = ok none ↔ ∀ part, meets row part = true := by
  constructor
  · intro passed part
    simp only [row_fault] at passed
    repeat' split at passed
    all_goals cases part <;> simp_all [meets]
  · intro all
    have keys := all .Keys
    have target := all .Target
    have reason := all .Reason
    have issue := all .Issue
    have sources := all .Sources
    simp_all [row_fault, meets]

/-- The part that a fault names is broken. -/
theorem row_fault_is_broken (row : Row) (part : RowFault)
    (judged : row_fault row = ok (some part)) : meets row part = false := by
  simp only [row_fault] at judged
  repeat' split at judged
  all_goals simp at judged
  all_goals subst judged; simp_all [meets]

/-- Every row gets a verdict. -/
theorem row_total (row : Row) : ∃ fault, row_fault row = ok fault := by
  simp only [row_fault]
  repeat' split
  all_goals exact ⟨_, rfl⟩

end LeanKernelTargets.Proofs
