-- SPDX-License-Identifier: Apache-2.0
namespace TypeFileName

structure Verdict where
  wrongName : Bool
  wrongExtra : Bool
  multiple : Bool
  severity : String
  nameFinding : String
  extraFinding : String
  status : Nat

def wrongName {α : Type} [DecidableEq α] (full leaf : α) : Bool :=
  decide (leaf ≠ full)

def classify (wrong : Bool) (severity : String) : String :=
  if wrong then severity else "clean"

/-- The model receives the full normalized filename from the declaration.
    The second declaration, when present, is the public enum Extra.
    Filename findings follow the configured severity; only the type-per-file
    finding always fails the check. -/
def inspect (full leaf visibility : String) (extra : Bool) (severity : String) : Verdict :=
  let counted := decide (visibility = "pub")
  let nameWrong := counted && wrongName full leaf
  let extraWrong := extra && wrongName "extra.rs" leaf
  let multiple := counted && extra
  let failed := multiple || (severity = "error" && (nameWrong || extraWrong))
  { wrongName := nameWrong
    wrongExtra := extraWrong
    multiple := multiple
    severity := severity
    nameFinding := classify nameWrong severity
    extraFinding := classify extraWrong severity
    status := if failed then 1 else 0 }

end TypeFileName
