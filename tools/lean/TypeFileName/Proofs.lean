-- SPDX-License-Identifier: Apache-2.0
import TypeFileName.Spec

/-! Source: tools/syn-check/specs/type_file_name.qnt, inspect and invariant.
    The spelling pairs in namesTest exercise the case conversion through the CLI. -/

namespace TypeFileName

variable (full leaf visibility : String) (extra : Bool)

theorem publicAcceptedIffFull :
    (inspect full leaf "pub" extra).wrongName = false ↔ leaf = full := by
  simp [inspect]

theorem shortenedRejected (short : String) (different : short ≠ full) :
    (inspect full short "pub" extra).wrongName = true := by
  simp [inspect, different]

theorem restrictedSkipped (restricted : visibility ≠ "pub") :
    (inspect full leaf visibility extra).wrongName = false ∧
    (inspect full leaf visibility extra).multiple = false := by
  simp [inspect, restricted]

theorem secondNameIndependent :
    (inspect full leaf visibility extra).wrongExtra = true ↔ extra = true ∧ leaf ≠ "extra.rs" := by
  simp [inspect]

theorem multipleIndependent :
    (inspect full leaf visibility extra).multiple = true ↔ visibility = "pub" ∧ extra = true := by
  simp [inspect]

theorem journalPort :
    (inspect "journal_port.rs" "port.rs" "pub" false).wrongName = true := by
  decide

end TypeFileName
