-- SPDX-License-Identifier: Apache-2.0
import ConfigInclude.PathPolicy

/-! Formal proofs for `TargetBase` and `IncludeFinding` of `fraktor-config-domain::include` (#1020): which target a
name in an `include` statement leads to, and what the statement stands for once that target was looked for.

The statements come from Lightbend `config` v1.4.9 `HOCON.md`. A name that is not absolute is resolved relative to
the document that includes it (`HOCON.md:1152-1157`, "Include semantics: locating resources"). What `file()` names is
a file name, which does not depend on the includer (`HOCON.md:1179-1182`). A missing target is an empty object, and
a missing `required()` target is an error (`HOCON.md:1051-1072`, "Include semantics: missing files and required
files").
-/

open Aeneas Aeneas.Std Result

namespace fraktor_config_domain
open include.include_path_policy include.target_base include.include_finding

/-- The target that a start names for a document in the directory `dir`, a list of byte values that is empty at the
root and ends with a slash elsewhere. -/
def targetFrom (dir path : List Nat) : TargetBase → Option (List Nat)
  | .Nowhere => none
  | .Root => some path
  | .Includer => some (dir ++ path)

/-- The start of a name, decided by the two functions in the order in which the loader calls them. -/
def startOf (path : Slice Std.U8) (isFile : Bool) : Result TargetBase := do
  let verdict ← IncludePathPolicy.judge .InsideRoot path
  TargetBase.decide verdict isFile

/-- For every name: a name that no platform allows has no target, an absolute name and a name in `file()` are their
own target, and every other name is one that leads on from the directory of the includer. -/
theorem include_target_meets_spec (path : Slice Std.U8) (isFile : Bool) :
    startOf path isFile ⦃ base => ∀ dir : List Nat,
      (¬ PathSpec.Valid (bytesOf path) → targetFrom dir (bytesOf path) base = none) ∧
      (PathSpec.Valid (bytesOf path) → isFile = true ∨ PathSpec.Absolute (bytesOf path) →
        targetFrom dir (bytesOf path) base = some (bytesOf path)) ∧
      (PathSpec.Valid (bytesOf path) → isFile = false → ¬ PathSpec.Absolute (bytesOf path) →
        targetFrom dir (bytesOf path) base = some (dir ++ bytesOf path)) ⦄ := by
  unfold startOf
  apply WP.spec_bind (path_judge_meets_spec .InsideRoot path)
  intro verdict hv
  simp only [PathSpec.judge, optIn, Bool.false_eq_true, ↓reduceIte] at hv
  by_cases hvalid : PathSpec.Valid (bytesOf path) <;> by_cases habs : PathSpec.Absolute (bytesOf path) <;>
    by_cases hesc : PathSpec.Escapes (bytesOf path) <;> cases verdict <;> cases isFile <;>
    simp_all [pathMeaning, TargetBase.decide, targetFrom]

/-- Only a valid relative name outside `file()` depends on where the includer is: it has two targets for two
includers, and every other name has the same one for all. -/
theorem include_target_depends_on_includer_iff (path : Slice Std.U8) (isFile : Bool) :
    startOf path isFile ⦃ base =>
      (∃ here there : List Nat, targetFrom here (bytesOf path) base ≠ targetFrom there (bytesOf path) base) ↔
        PathSpec.Valid (bytesOf path) ∧ isFile = false ∧ ¬ PathSpec.Absolute (bytesOf path) ⦄ := by
  apply WP.spec_mono (include_target_meets_spec path isFile)
  intro base h
  constructor
  · rintro ⟨here, there, hne⟩
    have h1 := h here
    have h2 := h there
    by_cases hvalid : PathSpec.Valid (bytesOf path)
    · by_cases hroot : isFile = true ∨ PathSpec.Absolute (bytesOf path)
      · exact absurd ((h1.2.1 hvalid hroot).trans (h2.2.1 hvalid hroot).symm) hne
      · exact ⟨hvalid, by simpa using fun hf => hroot (.inl hf), fun ha => hroot (.inr ha)⟩
    · exact absurd ((h1.1 hvalid).trans (h2.1 hvalid).symm) hne
  · rintro ⟨hvalid, hfile, hrel⟩
    refine ⟨[], [47], ?_⟩
    rw [(h []).2.2 hvalid hfile hrel, (h [47]).2.2 hvalid hfile hrel]
    simp

/-- What a finding stands for when `documents` were found: the fields of all of them in order, no field at all, or
no value. -/
def valueOf {α : Type} (documents : List (List α)) : IncludeFinding → Option (List α)
  | .Documents => some documents.flatten
  | .EmptyObject => some []
  | .Failure => none

/-- For every list of documents that `usize` can count: the statement fails if and only if a required target has no
document. Otherwise it stands for all fields that were found, and nothing that was found is left out. -/
theorem include_finding_meets_spec {α : Type} (documents : List (List α)) (count : Std.Usize)
    (hcount : count.val = documents.length) (isRequired : Bool) :
    IncludeFinding.decide count isRequired ⦃ finding =>
      (valueOf documents finding = none ↔ isRequired = true ∧ documents = []) ∧
      ∀ fields, valueOf documents finding = some fields → fields = documents.flatten ⦄ := by
  unfold IncludeFinding.decide
  cases documents <;> cases isRequired <;> split <;>
    first
    | (simp [valueOf]; done)
    | (exfalso; simp at hcount; scalar_tac)

end fraktor_config_domain
