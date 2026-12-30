-- SPDX-License-Identifier: Apache-2.0
import ConfigInclude.PathPolicy

/-! Lightbend config v1.4.9 `HOCON.md:1080-1101` requires all supported formats for a basename,
JSON before HOCON. See `config_include_sandbox_contract.qnt:20-21,79-81` (FORMATS and asksFor).
The case-sensitive suffix rule for other extensions follows the v1.4.9 observations in #1022.

The factory's `parseFile` action and `syntaxSelection` invariant are in
`crates/config/bundle/specs/interface/config_factory_load_layering_contract.qnt` (#1023).
The suffix theorem partitions every byte string into the two recognized extensions and
all other names. Only the latter can gain an extension, and only in an any-syntax call.

The scan compares equally long tails. Each equal byte shortens both tails by one, and the first
unequal byte rules out equality. At offset zero this is exactly the list suffix relation. The two
suffixes have equal length and differ, so at most one can select an exact file. -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_domain
open include.include_format include.file_selection

private theorem suffix_iff_drop (xs ys : List Nat) :
    ys <:+ xs ↔ xs.drop (xs.length - ys.length) = ys := by
  constructor
  · rintro ⟨pre, rfl⟩
    rw [List.length_append, Nat.add_sub_cancel, List.drop_left]
  · intro h
    refine ⟨xs.take (xs.length - ys.length), ?_⟩
    exact (congrArg (xs.take (xs.length - ys.length) ++ ·) h.symm).trans (List.take_append_drop _ _)

@[step]
private theorem suffix_loop_spec (target suffix : Slice Std.U8) (start : Std.Usize)
    (offset : Std.Usize) (h : offset.val ≤ suffix.val.length)
    (hend : target.val.length = start.val + suffix.val.length) :
    IncludeFormat.has_suffix_loop target suffix start offset ⦃ r =>
      r.val = suffix.val.length ↔ part target (start.val + offset.val) target.val.length =
        part suffix offset.val suffix.val.length ⦄ := by
  unfold IncludeFormat.has_suffix_loop
  simp only
  split
  · have ht := part_cons target (start.val + offset.val) target.val.length (by scalar_tac) (Nat.le_refl _)
    have hs := part_cons suffix offset.val suffix.val.length (by scalar_tac) (Nat.le_refl _)
    step as ⟨idx, hi⟩
    step with byte_spec as ⟨a, ha⟩
    step with byte_spec as ⟨b, hb⟩
    rw [hi] at ha
    rw [ht, hs, ← ha, ← hb, List.cons.injEq]
    split
    · rename_i hne
      have hv : a.val ≠ b.val := by
        intro heq
        have : a = b := by scalar_tac
        simp [this] at hne
      simp only [WP.spec_ok, hv, false_and, iff_false]
      scalar_tac
    · rename_i heq
      have hv : a.val = b.val := by simpa using heq
      step as ⟨next, hn⟩
      step as ⟨r, hr⟩
      rw [hr, hn, ← Nat.add_assoc]
      simp [hv]
  · have : offset.val = suffix.val.length := by scalar_tac
    simp [this, ← hend, part_self]
termination_by suffix.val.length - offset.val
decreasing_by scalar_decr_tac

/-- Exact suffix recognition for every byte string, including empty and overlong suffixes. -/
@[step]
theorem include_suffix_spec (target suffix : Slice Std.U8) :
    IncludeFormat.has_suffix target suffix ⦃ r => r = true ↔ bytesOf suffix <:+ bytesOf target ⦄ := by
  unfold IncludeFormat.has_suffix
  simp only
  split
  · simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
    intro hs
    have hl := hs.length_le
    simp [bytesOf] at hl
    scalar_tac
  · step as ⟨start, hs⟩
    step as ⟨r, hr⟩
    rw [Nat.add_zero, part_all] at hr
    rw [suffix_iff_drop]
    simp only [bytesOf, List.length_map, decide_eq_true_eq]
    have ht : part target start.val target.val.length =
        (target.val.map (·.val)).drop (target.val.length - suffix.val.length) := by
      unfold part
      have heq : start.val = target.val.length - suffix.val.length := by scalar_tac
      rw [List.take_of_length_le (by simp), heq]
    rw [← ht, ← hr]
    constructor <;> intro <;> scalar_tac

/-- Exactly the named format for a recognized extension, and both in merge order for every other target. -/
theorem include_formats_spec (target : Slice Std.U8) :
    IncludeFormat.probes target ⦃ probes =>
      (probes = (.Json, none) ↔ ".json".toList.map Char.toNat <:+ bytesOf target) ∧
      (probes = (.Conf, none) ↔ ".conf".toList.map Char.toNat <:+ bytesOf target) ∧
      (probes = (.Json, some .Conf) ↔
        ¬ ".json".toList.map Char.toNat <:+ bytesOf target ∧ ¬ ".conf".toList.map Char.toNat <:+ bytesOf target) ⦄ := by
  unfold IncludeFormat.probes
  step as ⟨s, hs⟩
  step as ⟨json, hj⟩
  rw [hs] at hj
  change json = true ↔ ".json".toList.map Char.toNat <:+ bytesOf target at hj
  split
  · rename_i h
    have hn : ¬ ".conf".toList.map Char.toNat <:+ bytesOf target := by
      intro hc
      have h1 := (suffix_iff_drop _ _).mp (hj.mp h)
      have h2 := (suffix_iff_drop _ _).mp hc
      have : ".json".toList.map Char.toNat = ".conf".toList.map Char.toNat := h1.symm.trans h2
      exact (by decide : ".json".toList.map Char.toNat ≠ ".conf".toList.map Char.toNat) this
    simp only [hj.mp h, hn]
    simp
  · rename_i h
    have hn := mt hj.mpr h
    step as ⟨s1, hs1⟩
    step as ⟨conf, hc⟩
    rw [hs1] at hc
    change conf = true ↔ ".conf".toList.map Char.toNat <:+ bytesOf target at hc
    split
    · rename_i ht
      simp only [hn, hc.mp ht]
      simp
    · rename_i hf
      simp only [hn, mt hc.mpr hf]
      simp

/-- An override selects a single parser on the original path or one extension of a basename.
Without an override only a basename reads two files, with HOCON last. -/
theorem file_selection_spec (target : Slice Std.U8) (anySyntax : Bool) (requested : Option IncludeFormat) :
    FileSelection.decide target anySyntax requested ⦃ result =>
      let json := ".json".toList.map Char.toNat <:+ bytesOf target
      let conf := ".conf".toList.map Char.toNat <:+ bytesOf target
      let basename := anySyntax = true ∧ ¬json ∧ ¬conf
      (result = .JsonThenConf ↔ basename ∧ requested = none) ∧
      (result = .Append .Json ↔ basename ∧ requested = some .Json) ∧
      (result = .Append .Conf ↔ basename ∧ requested = some .Conf) ∧
      (result = .Exact .Json ↔ ¬basename ∧ (requested = some .Json ∨ requested = none ∧ json)) ∧
      (result = .Exact .Conf ↔ ¬basename ∧ (requested = some .Conf ∨ requested = none ∧ ¬json)) ⦄ := by
  unfold FileSelection.decide
  apply WP.spec_bind (include_formats_spec target)
  rintro probes ⟨hj, hc, hb⟩
  have casesOf : probes = (.Json, none) ∨ probes = (.Conf, none) ∨ probes = (.Json, some .Conf) := by
    rw [hj, hc, hb]
    tauto
  simp only [← hj, ← hc]
  rcases casesOf with rfl | rfl | rfl <;> cases anySyntax <;> cases requested <;> simp

end fraktor_config_domain
