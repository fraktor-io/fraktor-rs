-- SPDX-License-Identifier: Apache-2.0

/-! Pure specification of `issue-labeler-domain` (#748):
    1. Case-insensitive ASCII byte folding (`lowerAsciiNat`) for GitHub label comparison.
    2. Glob token matching semantics (`SpecToken`, `globMatches`) for `.github/labeler.yml`
       patterns: `**/` (zero or more directories), `**` (any bytes including `/`),
       `*` (any bytes excluding `/`), and literal bytes.
    This specification module imports no proof or axiom module. -/

namespace IssueLabeler.Spec

/-- ASCII `'/'` byte value (`0x2F = 47`). -/
def slashByte : Nat := 47

/-- ASCII `'*'` byte value (`0x2A = 42`). -/
def starByte : Nat := 42

/-- Pure ASCII lowercase fold on byte values (`'A'..='Z'` -> `'a'..='z'`). -/
def lowerAsciiNat (b : Nat) : Nat :=
  if 65 ≤ b ∧ b ≤ 90 then b + 32 else b

/-- Pure glob token mirroring `issue_labeler_domain::glob_token::GlobToken`. -/
inductive SpecToken where
  | literal (byte : Nat)
  | star
  | doubleStar
  | doubleStarSlash
  deriving DecidableEq, Repr

/-- Helper for `SpecToken.star`: matches `cont` after consuming zero or more non-`'/'` bytes. -/
def matchStar (cont : List Nat → Bool) : List Nat → Bool
  | [] => cont []
  | c :: cs => cont (c :: cs) || (decide (c ≠ slashByte) && matchStar cont cs)

/-- Helper for `SpecToken.doubleStar`: matches `cont` after consuming any number of bytes
    (including `'/'`). -/
def matchDoubleStar (cont : List Nat → Bool) : List Nat → Bool
  | [] => cont []
  | c :: cs => cont (c :: cs) || matchDoubleStar cont cs

/-- Helper for `SpecToken.doubleStarSlash`: matches `cont` after consuming a non-empty prefix
    ending in `'/'` (`<anything>/`). -/
def matchAfterSlash (cont : List Nat → Bool) : List Nat → Bool
  | [] => false
  | c :: cs => (decide (c = slashByte) && cont cs) || matchAfterSlash cont cs

/-- Pure executable glob matcher implementing `.github/labeler.yml` semantics on tokenized
    patterns and byte lists:
    - `literal b` matches `[b]`
    - `star` matches any sequence of bytes without `'/'`
    - `doubleStar` matches any sequence of bytes including `'/'`
    - `doubleStarSlash` matches zero directories (`[]`) or `<anything>/`. -/
def globMatches : List SpecToken → List Nat → Bool
  | [] => fun text => text.isEmpty
  | .literal b :: rest => fun text =>
      match text with
      | [] => false
      | c :: cs => decide (c = b) && globMatches rest cs
  | .star :: rest => matchStar (globMatches rest)
  | .doubleStar :: rest => matchDoubleStar (globMatches rest)
  | .doubleStarSlash :: rest => fun text =>
      globMatches rest text || matchAfterSlash (globMatches rest) text

end IssueLabeler.Spec
