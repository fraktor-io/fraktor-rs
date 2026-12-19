-- SPDX-License-Identifier: Apache-2.0
import ModuleFile.Decision
import ModuleFile.Spec

/-! Source: tools/syn-check/specs/module_file.qnt, observe and invariant. -/

namespace ModuleFile

/-- A `#[path]` is read from the directory of the file it is in, however that file is loaded. -/
theorem pathReadsOwnDir (loadedByName : Bool) : readsOwnDir loadedByName true = true := by
  simp [readsOwnDir]

/-- A file loaded by `#[path]` reads its `mod leaf;` items from its own directory (#1808). -/
theorem pathLoadedReadsOwnDir (hasPath : Bool) : readsOwnDir false hasPath = true := by
  cases hasPath <;> simp [readsOwnDir]

/-- Only a file loaded by its name, without a `#[path]` on the item, reads from the directory named
    after it. -/
theorem namedSubdirIff (loadedByName hasPath : Bool) :
    readsOwnDir loadedByName hasPath = false ↔ loadedByName = true ∧ hasPath = false := by
  cases loadedByName <;> cases hasPath <;> simp [readsOwnDir]

open Aeneas Aeneas.Std Result module_file_domain

/-- The extracted `reads_own_dir` computes `readsOwnDir`. -/
theorem readsOwnDirRefines (loadedByName hasPath : Bool) :
    reads_own_dir loadedByName hasPath ⦃ r => r = readsOwnDir loadedByName hasPath ⦄ := by
  unfold reads_own_dir
  cases hasPath <;> cases loadedByName <;> simp [readsOwnDir, WP.spec_ok]

end ModuleFile
