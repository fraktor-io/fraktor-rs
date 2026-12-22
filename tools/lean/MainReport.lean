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
def rowFault (fileExists : Bool) (count : Nat) : Option main_report.RowFault :=
  match fileExists, count with
  | true, 0 => some .NoRow
  | true, 1 => none
  | true, _ => some .Repeated
  | false, 0 => none
  | false, _ => some .NoFile

/-- The Rust function computes `rowFault`: it splits on the file and on zero, one or more rows. -/
theorem row_fault_spec (fileExists : Bool) (rows : Usize) :
    main_report.row_fault fileExists rows = ok (rowFault fileExists rows.val) := by
  cases fileExists <;> rcases h : rows.val with _ | _ | n <;> simp [main_report.row_fault, rowFault, h]

/-- `passesOnlyWhenTableMatchesFiles`: a name passes exactly when it has a file and one row, or
neither. -/
theorem row_fault_passes_iff (fileExists : Bool) (rows : Usize) :
    main_report.row_fault fileExists rows = ok none ↔
      (fileExists = true ∧ rows.val = 1) ∨ (fileExists = false ∧ rows.val = 0) := by
  rw [row_fault_spec]
  cases fileExists <;> rcases h : rows.val with _ | _ | n <;> simp [rowFault]

/-- `namesTheWorkflowAtFault`, first half: a file is reported as unlisted exactly when it has no
row. -/
theorem row_fault_no_row_iff (fileExists : Bool) (rows : Usize) :
    main_report.row_fault fileExists rows = ok (some .NoRow) ↔ fileExists = true ∧ rows.val = 0 := by
  rw [row_fault_spec]
  cases fileExists <;> rcases h : rows.val with _ | _ | n <;> simp [rowFault]

/-- `namesTheWorkflowAtFault`, second half: a name without a file is reported exactly when a row
names it. -/
theorem row_fault_no_file_iff (fileExists : Bool) (rows : Usize) :
    main_report.row_fault fileExists rows = ok (some .NoFile) ↔ fileExists = false ∧ 0 < rows.val := by
  rw [row_fault_spec]
  cases fileExists <;> rcases h : rows.val with _ | _ | n <;> simp [rowFault]

end workflows_domain
