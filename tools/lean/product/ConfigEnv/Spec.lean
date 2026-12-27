-- SPDX-License-Identifier: Apache-2.0
import ConfigEnv.Types

/-! The rules of Lightbend `config` v1.4.9 for the names of `CONFIG_FORCE_` variables, on lists
(`README.md:676-685`, #1017). -/

open Aeneas Aeneas.Std

namespace fraktor_config_domain.EnvSpec

/-- The byte `_`. -/
def underscore : Std.U8 := 95#u8

/-- The bytes of `CONFIG_FORCE_` (`README.md:677`). -/
def forcePrefix : List Std.U8 :=
  [67#u8, 79#u8, 78#u8, 70#u8, 73#u8, 71#u8, 95#u8, 70#u8, 79#u8, 82#u8, 67#u8, 69#u8, 95#u8]

/-- The bytes are the text of the README. -/
theorem forcePrefix_text : forcePrefix.map (·.val) = "CONFIG_FORCE_".toList.map Char.toNat := by
  decide

/-- The number of underscores that `bytes` starts with. -/
def leadingRun : List Std.U8 → Nat
  | [] => 0
  | byte :: rest => if byte = underscore then leadingRun rest + 1 else 0

/-- What a run of underscores becomes: `.`, `-`, or `_` (`README.md:680-682`). The README gives a
    longer run no meaning. -/
def separator : Nat → Option Std.U8
  | 1 => some 46#u8
  | 2 => some 45#u8
  | 3 => some 95#u8
  | _ => none

/-- The key that the bytes after the prefix spell, or `none` when a run of underscores has no
    meaning. -/
def key : List Std.U8 → Option (List Std.U8)
  | [] => some []
  | byte :: rest =>
    if byte = underscore then
      (separator (leadingRun rest + 1)).bind fun mark =>
        (key (rest.drop (leadingRun rest))).map (mark :: ·)
    else (key rest).map (byte :: ·)
termination_by bytes => bytes.length
decreasing_by all_goals simp

end fraktor_config_domain.EnvSpec
