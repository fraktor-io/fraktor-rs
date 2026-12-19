-- SPDX-License-Identifier: Apache-2.0
import WasmDeps.Funs

open Aeneas Aeneas.Std Result
namespace wasm_deps_domain

/-- A file is listed exactly when cargo built it as a compiler artifact, it is an rlib, and it was
built for the target. -/
theorem listed_iff (f : File) :
    listed f = ok true ↔ f.compiler_artifact = true ∧ f.rlib = true ∧ f.for_target = true := by
  obtain ⟨c, r, t⟩ := f
  cases c <;> cases r <;> cases t <;> simp [listed]

/-- A host file, such as the rlib of a build script or a proc macro, is never listed. -/
theorem host_never_listed (c r : Bool) : listed ⟨c, r, false⟩ = ok false := by
  cases c <;> cases r <;> rfl

/-- A file that is not an rlib, such as an `.rmeta`, is never listed. -/
theorem non_rlib_never_listed (c t : Bool) : listed ⟨c, false, t⟩ = ok false := by
  cases c <;> cases t <;> rfl

/-- A file on a line that is not a compiler artifact is never listed. -/
theorem non_artifact_never_listed (r t : Bool) : listed ⟨false, r, t⟩ = ok false := by
  cases r <;> cases t <;> rfl

/-- The listing passes exactly when it names a directory. -/
theorem outcome_listed_iff (any : Bool) : outcome any = ok Outcome.Listed ↔ any = true := by
  cases any <;> simp [outcome]

/-- Neither decision fails. -/
theorem total (f : File) (any : Bool) : (∃ b, listed f = ok b) ∧ ∃ o, outcome any = ok o := by
  obtain ⟨c, r, t⟩ := f
  cases c <;> cases r <;> cases t <;> cases any <;> exact ⟨⟨_, rfl⟩, ⟨_, rfl⟩⟩

end wasm_deps_domain
