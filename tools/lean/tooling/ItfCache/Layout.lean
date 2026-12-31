-- SPDX-License-Identifier: Apache-2.0
import ItfCache.MutantEntry

/-!
Which entries a manifest file `itf-cache/manifests/<spec_stem>.json` may hold, and which layout of
the cache is valid (#3889).

`InDirectory` states ownership on the bytes of an entry ID or a path, and `LayoutHolds` states for
each verdict the situation that it reports. They translate `isOwner` and `faults` of
`tools/xtask/itf-cache-domain/specs/boundary/itf_cache_layout_boundary.qnt`.

The step from the file system to the facts is not extracted. The tests and the replay of the
`xtask itf-cache` commands cover it.
-/

open Aeneas Aeneas.Std Result
namespace itf_cache_domain.Layout
open layout
open MutantEntry (bytes values values_length values_drop matches_at_spec)

/-! ### Ownership -/

/-- `text` starts with the directory name `directory` and the `/` after it. -/
def InDirectory (directory text : List Nat) : Prop := directory ++ [47] <+: text

/-- The manifest file of `stem` owns an entry when its ID starts with `<stem>/` and its trace with
`itf-cache/traces/<stem>/`. -/
def Owns (stem entry trace : List Nat) : Prop :=
  InDirectory stem entry ∧ InDirectory (bytes "itf-cache/traces/" ++ stem) trace

theorem append_prefix_iff (first second text : List Nat) :
    first ++ second <+: text ↔ first <+: text ∧ second <+: text.drop first.length := by
  constructor
  · rintro ⟨rest, rfl⟩
    exact ⟨⟨second ++ rest, by simp⟩, ⟨rest, by simp⟩⟩
  · rintro ⟨⟨tail, rfl⟩, h⟩
    rw [List.drop_left] at h
    exact (List.prefix_append_right_inj first).mpr h

theorem slash_prefix_iff (text : List Nat) : [47] <+: text ↔ text.head? = some 47 := by
  cases text with
  | nil => simp
  | cons c rest => simp [List.cons_prefix_cons, eq_comm]

/-- Two stems without `/` that both own an entry ID are the same. So an entry ID can occur in two
manifest files only when one of them does not own it. -/
theorem owner_unique (first : List Nat) : ∀ (second entry : List Nat), 47 ∉ first → 47 ∉ second →
    InDirectory first entry → InDirectory second entry → first = second := by
  induction first with
  | nil =>
    intro second entry _ hsecond hfirst hother
    cases second with
    | nil => rfl
    | cons d second =>
      obtain ⟨rest, rfl⟩ := hfirst
      simp only [InDirectory, List.nil_append, List.cons_append, List.cons_prefix_cons] at hother
      simp only [List.mem_cons, not_or] at hsecond
      exact absurd hother.1.symm hsecond.1
  | cons c first ih =>
    intro second entry hfirst hsecond howns hother
    obtain ⟨rest, rfl⟩ := howns
    simp only [List.mem_cons, not_or] at hfirst
    cases second with
    | nil =>
      simp only [InDirectory, List.nil_append, List.cons_append, List.cons_prefix_cons] at hother
      exact absurd hother.1 hfirst.1
    | cons d second =>
      simp only [List.mem_cons, not_or] at hsecond
      simp only [InDirectory, List.cons_append, List.cons_prefix_cons] at hother
      rw [hother.1, ih second _ hfirst.2 hsecond.2 ⟨rest, rfl⟩ hother.2]

theorem is_directory_at_spec (text : Slice U8) (offset : Usize) (word : Slice U8)
    (inside : offset.val ≤ text.length) :
    is_directory_at text offset word ⦃ r =>
      r = true ↔ InDirectory (values word) ((values text).drop offset.val) ⦄ := by
  unfold is_directory_at
  step with matches_at_spec text offset word inside as ⟨found, hfound⟩
  simp only [InDirectory, append_prefix_iff, slash_prefix_iff, ← hfound]
  cases found with
  | false => simp
  | true =>
    have fits := (hfound.mp rfl).length_le
    rw [List.length_drop, values_length, values_length] at fits
    simp only [↓reduceIte, true_and]
    step as ⟨last, hlast⟩
    rw [List.drop_drop, values_length]
    by_cases more : last < Slice.len text
    · simp only [more, ↓reduceIte]
      step as ⟨next, hnext⟩
      rw [values_drop text (offset.val + word.length) (by scalar_tac)]
      simp only [SEPARATOR, hnext, hlast, List.head?_cons, Option.some.injEq, decide_eq_true_eq]
      constructor
      · intro h; simp_all
      · intro h; exact UScalar.eq_of_val_eq (by simpa using h)
    · have : (values text).drop (offset.val + word.length) = [] := by
        apply List.drop_eq_nil_of_le
        rw [values_length]
        scalar_tac
      simp [more, this]

theorem values_trace_root : values TRACE_ROOT = bytes "itf-cache/traces/" := by
  simp only [TRACE_ROOT]; decide

/-- For all byte strings, the extracted function terminates without a panic and names the first of
the two parts of ownership that does not hold. -/
theorem placement_verdict_iff (stem entry trace : Slice U8) :
    placement_verdict stem entry trace ⦃ v =>
      (v = .Owned ↔ Owns (values stem) (values entry) (values trace)) ∧
      (v = .ForeignEntry ↔ ¬ InDirectory (values stem) (values entry)) ∧
      (v = .ForeignTrace ↔ InDirectory (values stem) (values entry) ∧
        ¬ InDirectory (bytes "itf-cache/traces/" ++ values stem) (values trace)) ⦄ := by
  have split : InDirectory (bytes "itf-cache/traces/" ++ values stem) (values trace) ↔
      values TRACE_ROOT <+: values trace ∧
        InDirectory (values stem) ((values trace).drop (values TRACE_ROOT).length) := by
    simp only [InDirectory, values_trace_root, List.append_assoc, append_prefix_iff (bytes _)]
  unfold placement_verdict Owns
  step with is_directory_at_spec entry 0#usize stem (by simp) as ⟨owned, howned⟩
  simp only [List.drop_zero] at howned
  rw [split, ← howned]
  cases owned with
  | false => simp
  | true =>
    simp only [↓reduceIte, true_and, not_true_eq_false]
    step with matches_at_spec trace 0#usize TRACE_ROOT (by simp) as ⟨root, hroot⟩
    simp only [List.drop_zero] at hroot
    rw [← hroot]
    cases root with
    | false => simp
    | true =>
      have fits := (hroot.mp rfl).length_le
      rw [values_length, values_length] at fits
      simp only [↓reduceIte, true_and]
      step with is_directory_at_spec trace (Slice.len TRACE_ROOT) stem (by scalar_tac)
        as ⟨inside, hinside⟩
      have hlen : (Slice.len TRACE_ROOT).val = (values TRACE_ROOT).length := by
        rw [values_length]; simp
      rw [hlen] at hinside
      rw [← hinside]
      cases inside <;> simp

/-- Names of the same start, a missing `/` and a nested directory do not count as the stem. -/
theorem documented_placements :
    Owns (bytes "demo") (bytes "demo/init") (bytes "itf-cache/traces/demo/init.itf.json") ∧
      ¬ InDirectory (bytes "demo") (bytes "demo") ∧
      ¬ InDirectory (bytes "demo") (bytes "demo_more/init") ∧
      ¬ InDirectory (bytes "demo") (bytes "other/demo/init") ∧
      ¬ InDirectory (bytes "demo") [] := by
  unfold Owns InDirectory
  decide

/-! ### The layout -/

/-- Nothing but `<spec_stem>.json` files lies in the manifest directory, and the single manifest of
all specs is gone. -/
def OnlyManifests (f : LayoutFacts) : Prop :=
  f.legacy_manifest_present = false ∧ f.stray_files.val = 0

/-- There are manifest files, and each has an entry. -/
def Filled (f : LayoutFacts) : Prop :=
  OnlyManifests f ∧ f.manifest_files.val ≠ 0 ∧ f.empty_manifests.val = 0

/-- Each entry sits in the one manifest file that owns it. -/
def Placed (f : LayoutFacts) : Prop :=
  Filled f ∧ f.foreign_entries.val = 0 ∧ f.duplicate_entries.val = 0

/-- The situation that a verdict on the layout reports. -/
def LayoutHolds (f : LayoutFacts) : LayoutVerdict → Prop
  | .Valid => Placed f ∧ f.orphan_traces.val = 0
  | .LegacyManifest => f.legacy_manifest_present = true
  | .StrayFiles => f.legacy_manifest_present = false ∧ f.stray_files.val ≠ 0
  | .NoManifests => OnlyManifests f ∧ f.manifest_files.val = 0
  | .EmptyManifests => OnlyManifests f ∧ f.manifest_files.val ≠ 0 ∧ f.empty_manifests.val ≠ 0
  | .ForeignEntries => Filled f ∧ f.foreign_entries.val ≠ 0
  | .DuplicateEntries => Filled f ∧ f.foreign_entries.val = 0 ∧ f.duplicate_entries.val ≠ 0
  | .OrphanTraces => Placed f ∧ f.orphan_traces.val ≠ 0

/-- The verdict on the layout is `v` exactly in the situation that `v` reports, for every `u32`
count. -/
theorem layout_verdict_iff (f : LayoutFacts) (v : LayoutVerdict) :
    layout_verdict f = ok v ↔ LayoutHolds f v := by
  have positive (n : Std.U32) : n > 0#u32 ↔ n.val ≠ 0 := by scalar_tac
  have zero (n : Std.U32) : n = 0#u32 ↔ n.val = 0 := by scalar_tac
  cases f with
  | mk legacy files stray empty foreign duplicate orphan =>
    unfold layout_verdict
    simp only [positive, zero]
    cases legacy <;> by_cases h1 : stray.val = 0 <;> by_cases h2 : files.val = 0 <;>
      by_cases h3 : empty.val = 0 <;> by_cases h4 : foreign.val = 0 <;>
      by_cases h5 : duplicate.val = 0 <;> by_cases h6 : orphan.val = 0 <;> cases v <;>
      simp [LayoutHolds, Placed, Filled, OnlyManifests, h1, h2, h3, h4, h5, h6]

/-- The layout is valid exactly when none of its faults occurs. -/
theorem layout_valid_iff (f : LayoutFacts) :
    layout_verdict f = ok .Valid ↔
      f.legacy_manifest_present = false ∧ f.stray_files.val = 0 ∧ f.manifest_files.val ≠ 0 ∧
        f.empty_manifests.val = 0 ∧ f.foreign_entries.val = 0 ∧ f.duplicate_entries.val = 0 ∧
        f.orphan_traces.val = 0 := by
  simp [layout_verdict_iff, LayoutHolds, Placed, Filled, OnlyManifests, and_assoc]

end itf_cache_domain.Layout
