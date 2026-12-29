-- SPDX-License-Identifier: Apache-2.0
import Mathlib.Data.List.Basic

/-! The paths that `include file()` may name, stated on lists of byte values without the extracted Rust.

The rules are those of `docs/design/config-hocon-architecture.md`, section 3.3 (`IncludePathPolicy`) and OD-12: by
default a path is relative and its `..` segments stay below the base root. No text of Lightbend `config` v1.4.9 or
Apache Pekko v2.0.0 limits an include in this way.

The segments `.` and `..` and the slash come from POSIX.1-2017, section 4.13 (pathname resolution). The backslash
and the drive come from the Windows documentation "File path formats on Windows systems".
-/

namespace PathSpec

/-- What a path is. -/
inductive Verdict where
  | accepted
  | invalid
  | absolute
  | aboveRoot

/-- A path names something, and no byte of it is NUL, which no platform allows in a path. -/
def Valid (path : List Nat) : Prop := path ≠ [] ∧ 0 ∉ path

/-- `A` to `Z` or `a` to `z`. -/
def Letter (byte : Nat) : Prop := (65 ≤ byte ∧ byte ≤ 90) ∨ (97 ≤ byte ∧ byte ≤ 122)

/-- The path starts with a slash, with a backslash, or with a drive such as `C:`. -/
def Absolute (path : List Nat) : Prop :=
  path.head? = some 47 ∨ path.head? = some 92 ∨ ∃ drive rest, path = drive :: 58 :: rest ∧ Letter drive

/-- The names between the bytes that separate them: a slash, and `extra` where a platform has a second one. -/
def segments (extra : Nat) (path : List Nat) : List (List Nat) :=
  path.splitOnP fun byte => byte = 47 ∨ byte = extra

/-- The segment `..`, which goes one directory up. -/
def up (segment : List Nat) : Bool := segment = [46, 46]

/-- A segment that goes one directory down. The empty segment and `.` stay where they are. -/
def down (segment : List Nat) : Bool := segment ≠ [] ∧ segment ≠ [46] ∧ segment ≠ [46, 46]

/-- Somewhere on its way, the path has gone up more often than down. -/
def Above (extra : Nat) (path : List Nat) : Prop :=
  ∃ way, way <+: segments extra path ∧ way.countP down < way.countP up

/-- The path climbs above the root where only the slash separates names, or where the backslash does so as well. -/
def Escapes (path : List Nat) : Prop := Above 47 path ∨ Above 92 path

open Classical in
/-- What the policy says about a path. `optIn` is whether the caller allows paths outside the root. -/
noncomputable def judge (optIn : Bool) (path : List Nat) : Verdict :=
  if ¬ Valid path then .invalid
  else if optIn then .accepted
  else if Absolute path then .absolute
  else if Escapes path then .aboveRoot
  else .accepted

end PathSpec
