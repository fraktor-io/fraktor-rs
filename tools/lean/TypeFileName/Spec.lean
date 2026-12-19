-- SPDX-License-Identifier: Apache-2.0
namespace TypeFileName

structure Verdict where
  wrongName : Bool
  wrongExtra : Bool
  multiple : Bool
  status : Nat

def wrongName {α : Type} [DecidableEq α] (full leaf : α) : Bool :=
  decide (leaf ≠ full)

/-- The model receives the full normalized filename from the declaration.
    The second declaration, when present, is the public enum Extra.
    Filename findings are warnings; only the type-per-file finding fails the check. -/
def inspect (full leaf visibility : String) (extra : Bool) : Verdict :=
  let counted := decide (visibility = "pub")
  let publicExtra := counted && extra
  { wrongName := counted && wrongName full leaf
    wrongExtra := extra && wrongName "extra.rs" leaf
    multiple := publicExtra
    status := if publicExtra then 1 else 0 }

end TypeFileName
