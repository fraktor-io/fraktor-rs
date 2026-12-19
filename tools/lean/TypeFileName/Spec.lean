-- SPDX-License-Identifier: Apache-2.0
namespace TypeFileName

structure Verdict where
  wrongName : Bool
  wrongExtra : Bool
  multiple : Bool

/-- The model receives the full normalized filename from the declaration.
    The second declaration, when present, is the public enum Extra. -/
def inspect (full leaf visibility : String) (extra : Bool) : Verdict :=
  let counted := decide (visibility = "pub")
  { wrongName := counted && decide (leaf ≠ full)
    wrongExtra := extra && decide (leaf ≠ "extra.rs")
    multiple := counted && extra }

end TypeFileName
