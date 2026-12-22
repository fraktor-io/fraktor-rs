-- SPDX-License-Identifier: Apache-2.0
import Aeneas
import MainReport.Funs

/-! The check that every workflow file has one row in the failure report table (#2235).

Source: `rowFault`, `passesOnlyWhenTableMatchesFiles` and `namesTheWorkflowAtFault` of
`tools/xtask/specs/main_report.qnt`. The invariants range over a set of names; the theorems state
them for one name, which is what the Rust function judges. -/

open Aeneas Aeneas.Std Result

namespace workflows_domain

/-- `rowFault` of the model, for any number of rows. -/
def rowFault (fileExists : Bool) (count jobCount : Nat) : Option main_report.RowFault :=
  match fileExists, count, jobCount with
  | true, 0, _ => some .NoRow
  | true, 1, 0 => none
  | true, 1, 1 => none
  | true, _, _ => some .Repeated
  | false, 0, 0 => none
  | false, _, _ => some .NoFile

/-- The Rust function computes `rowFault`: it splits on the file and on zero, one or more rows. -/
theorem row_fault_spec (fileExists : Bool) (rows jobRows : Usize) :
    main_report.row_fault fileExists rows jobRows = ok (rowFault fileExists rows.val jobRows.val) := by
  cases fileExists <;> rcases h : rows.val with _ | _ | n <;> rcases k : jobRows.val with _ | _ | m <;>
    simp [main_report.row_fault, rowFault, h, k]

/-- `passesOnlyWhenTableMatchesFiles`: a name passes exactly when it has a file, one row and no
repeated job, or nothing at all. -/
theorem row_fault_passes_iff (fileExists : Bool) (rows jobRows : Usize) :
    main_report.row_fault fileExists rows jobRows = ok none ↔
      (fileExists = true ∧ rows.val = 1 ∧ jobRows.val ≤ 1) ∨
        (fileExists = false ∧ rows.val = 0 ∧ jobRows.val = 0) := by
  rw [row_fault_spec]
  cases fileExists <;> rcases h : rows.val with _ | _ | n <;> rcases k : jobRows.val with _ | _ | m <;>
    simp [rowFault]

/-- `namesTheWorkflowAtFault`, first part: a file is reported as unlisted exactly when no row is
about the whole workflow. -/
theorem row_fault_no_row_iff (fileExists : Bool) (rows jobRows : Usize) :
    main_report.row_fault fileExists rows jobRows = ok (some .NoRow) ↔ fileExists = true ∧ rows.val = 0 := by
  rw [row_fault_spec]
  cases fileExists <;> rcases h : rows.val with _ | _ | n <;> rcases k : jobRows.val with _ | _ | m <;>
    simp [rowFault]

/-- `namesTheWorkflowAtFault`, second part: a listed file is reported as repeated exactly when the
workflow or one of its jobs has two rows. -/
theorem row_fault_repeated_iff (fileExists : Bool) (rows jobRows : Usize) :
    main_report.row_fault fileExists rows jobRows = ok (some .Repeated) ↔
      fileExists = true ∧ (1 < rows.val ∨ (rows.val = 1 ∧ 1 < jobRows.val)) := by
  rw [row_fault_spec]
  cases fileExists <;> rcases h : rows.val with _ | _ | n <;> rcases k : jobRows.val with _ | _ | m <;>
    simp [rowFault]

/-- `namesTheWorkflowAtFault`, third part: a name without a file is reported exactly when a row
names it, be it about the workflow or about a job. -/
theorem row_fault_no_file_iff (fileExists : Bool) (rows jobRows : Usize) :
    main_report.row_fault fileExists rows jobRows = ok (some .NoFile) ↔
      fileExists = false ∧ (0 < rows.val ∨ 0 < jobRows.val) := by
  rw [row_fault_spec]
  cases fileExists <;> rcases h : rows.val with _ | _ | n <;> rcases k : jobRows.val with _ | _ | m <;>
    simp [rowFault]

end workflows_domain
