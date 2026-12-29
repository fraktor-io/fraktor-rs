-- SPDX-License-Identifier: Apache-2.0
import ConfigResolve.Funs

/-! Formal proofs for `LookupPlace` and `LookupStep` of `fraktor-config-domain::resolve` (#1021): the order in which
the path of a substitution is looked up.

The statements come from Lightbend `config` v1.4.9 `HOCON.md`. A substitution in an included document is looked up
relative to the root of that document first, which is the object with the `include` statement, and relative to the root
of the including configuration second (`HOCON.md:1008-1049`, "Include semantics: substitution"). A path that is not
found in the configuration falls back to the environment (`HOCON.md:614-622`). A substitution that leads back to its own
field has found that field, and is an error or undefined when nothing is left there (`HOCON.md:849-853`).

They formalize `includedSubstitutionRelativized` in
`crates/config/kernel/specs/interface/config_include_contract.qnt`. -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_domain
open resolve.lookup_place resolve.lookup_step

section
variable {Key Value : Type}

/-- What a substitution reads. `tree` and `env` give the value at a path, and `closes` tells whether a reference to a
path leads back to a value that is being evaluated. `site` is the path of the object with the `include` statement, which
is empty at the root and outside of included documents, and `written` is the path as the document has it. -/
def includedValue (tree env : List Key → Option Value) (closes : List Key → Bool) (site written : List Key) :
    Option Value :=
  match tree (site ++ written) with
  | some value => some value
  | none =>
    if site ≠ [] ∧ closes (site ++ written) = true then none
    else (tree written).or (env written)

/-- The lookup of `path` at `place`, driven by the extracted decisions. `fromRoot` is the lookup that comes after the
include site. -/
def lookAt (tree env : List Key → Option Value) (closes : List Key → Bool) (path : List Key)
    (includeKeys : Std.Usize) (fromRoot : Result (Option Value)) (place : LookupPlace) : Result (Option Value) := do
  let skipped ← LookupPlace.skipped_keys place includeKeys
  let target := path.drop skipped.val
  let step ← LookupPlace.after place (tree target).isSome (closes target)
  match step with
  | .Value => ok (tree target)
  | .Root => fromRoot
  | .Environment => ok (env target)
  | .Missing => ok none

/-- The whole lookup. A lookup at the root that asked for the root once more would fail. -/
def lookUp (tree env : List Key → Option Value) (closes : List Key → Bool) (path : List Key)
    (includeKeys : Std.Usize) : Result (Option Value) := do
  let place ← LookupPlace.first includeKeys
  lookAt tree env closes path includeKeys (lookAt tree env closes path includeKeys (fail .panic) .Root) place

private theorem first_zero (includeKeys : Std.Usize) (h : includeKeys.val = 0) :
    LookupPlace.first includeKeys = ok .Root := by
  unfold LookupPlace.first
  rw [ite_eq_right (by scalar_tac)]

private theorem first_pos (includeKeys : Std.Usize) (h : includeKeys.val ≠ 0) :
    LookupPlace.first includeKeys = ok .IncludeSite := by
  unfold LookupPlace.first
  rw [ite_eq_left (by scalar_tac)]

private theorem lookAt_root (tree env : List Key → Option Value) (closes : List Key → Bool) (path : List Key)
    (includeKeys : Std.Usize) (fromRoot : Result (Option Value)) :
    lookAt tree env closes path includeKeys fromRoot .Root =
      ok ((tree (path.drop includeKeys.val)).or (env (path.drop includeKeys.val))) := by
  unfold lookAt LookupPlace.skipped_keys LookupPlace.after
  simp only [bind_ok]
  cases tree (path.drop includeKeys.val) <;> simp

private theorem lookAt_site (tree env : List Key → Option Value) (closes : List Key → Bool) (path : List Key)
    (includeKeys : Std.Usize) (fromRoot : Result (Option Value)) :
    lookAt tree env closes path includeKeys fromRoot .IncludeSite =
      match tree path, closes path with
      | some value, _ => ok (some value)
      | none, true => ok none
      | none, false => fromRoot := by
  have hdrop : path.drop (0#usize : Std.Usize).val = path := by simp
  unfold lookAt LookupPlace.skipped_keys LookupPlace.after
  simp only [bind_ok, hdrop]
  cases tree path <;> cases closes path <;> simp

/-- For every configuration, environment, include site and path: the lookup reads what `includedValue` says. -/
theorem included_lookup_order (tree env : List Key → Option Value) (closes : List Key → Bool)
    (site written : List Key) (includeKeys : Std.Usize) (hkeys : includeKeys.val = site.length) :
    lookUp tree env closes (site ++ written) includeKeys = ok (includedValue tree env closes site written) := by
  have hdrop : (site ++ written).drop includeKeys.val = written := by rw [hkeys, List.drop_left]
  unfold lookUp
  cases site with
  | nil =>
    rw [first_zero includeKeys (by simpa using hkeys), bind_ok, lookAt_root, hdrop]
    unfold includedValue
    rw [List.nil_append]
    cases tree written <;> simp
  | cons key keys =>
    rw [first_pos includeKeys (by simp [hkeys]), bind_ok, lookAt_site, lookAt_root, hdrop]
    unfold includedValue
    cases tree (key :: keys ++ written) <;> cases closes (key :: keys ++ written) <;> simp

/-- The lookup ends for every path and every number of keys, also for one that is larger than the path has keys. -/
theorem lookup_ends_for_every_number_of_keys (tree env : List Key → Option Value) (closes : List Key → Bool)
    (path : List Key) (includeKeys : Std.Usize) :
    ∃ value, lookUp tree env closes path includeKeys = ok value := by
  unfold lookUp
  by_cases h : includeKeys.val = 0
  · rw [first_zero includeKeys h, bind_ok, lookAt_root]
    exact ⟨_, rfl⟩
  · rw [first_pos includeKeys h, bind_ok, lookAt_site, lookAt_root]
    cases tree path <;> cases closes path <;> exact ⟨_, rfl⟩

end

end fraktor_config_domain
