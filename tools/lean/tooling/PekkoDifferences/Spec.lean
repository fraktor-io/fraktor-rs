-- SPDX-License-Identifier: Apache-2.0
import Mathlib.Data.Nat.Digits.Lemmas
import PekkoDifferences.Types

/-! What `xtask pekko-differences` promises (#1827, #2164). It reads the tree once and keeps no state,
so no `.qnt` models it. The statements come from `docs/guides/porting-and-design.md` §8 and from the
rules that it points to, `docs/pekko-differences/README.md`: each difference has a file of its own
whose name matches `[a-z0-9][a-z0-9-]*\.yaml`, the seven fields are texts and only `pekko_source` and
`resolution_plan` may be empty, a temporary difference is open and names its issue as `#N`, a resolved
one is deleted, `api_visible` is only ever `false` and only on a difference that stays, and a ported
node has no open temporary difference.

The category starts with `Temporary`, or with `一時的` in an older entry, and a status that starts with
`closed` is rejected. A reference to an issue is `#N`, or `issues/N` as in a link to GitHub, and the
people who write them also use full-width digits. A text is the list of its code points.

Reading YAML, trimming a text, the order of the entries, and the messages are not extracted.
`tools/xtask/tests/pekko_differences.rs` tests them. -/

namespace PekkoDifferences.Spec
open Aeneas.Std check_domain.pekko_differences

/-- Each difference has its own file, so the list is a directory and the single file is gone. -/
def IsUsable (place : Place) : Prop :=
  place.is_file = false ∧ place.has_legacy = false ∧ place.is_directory = true

/-- `[a-z0-9]` -/
def IsStart (byte : Nat) : Prop := (97 ≤ byte ∧ byte ≤ 122) ∨ (48 ≤ byte ∧ byte ≤ 57)

/-- `[a-z0-9-]` -/
def IsPart (byte : Nat) : Prop := IsStart byte ∨ byte = 45

/-- `.yaml` -/
def suffix : List Nat := [46, 121, 97, 109, 108]

/-- The language of `[a-z0-9][a-z0-9-]*\.yaml`, over the bytes of a name. -/
def IsEntryName (file : List Nat) : Prop :=
  ∃ first rest, file = first :: rest ++ suffix ∧ IsStart first ∧ ∀ byte ∈ rest, IsPart byte

def state (fields : Fields) : Field → FieldState
  | .Category => fields.category
  | .Topic => fields.topic
  | .PekkoSource => fields.pekko_source
  | .CurrentBehavior => fields.current_behavior
  | .Issue => fields.issue
  | .ResolutionPlan => fields.resolution_plan
  | .Status => fields.status

/-- The source in Pekko and the plan may be empty, because a difference may have neither. -/
def MayBeEmpty (field : Field) : Prop := field = .PekkoSource ∨ field = .ResolutionPlan

def IsFilledIn (fields : Fields) : Prop :=
  ∀ field, state fields field = .Filled ∨ (state fields field = .Blank ∧ MayBeEmpty field)

/-- The code points of a text. -/
def points (text : String) : List Nat := text.toList.map Char.toNat

/-- The word as it is, or with any of its letters in upper case. -/
def AnyCase (word : String) (text : List Nat) : Prop :=
  List.Forall₂ (fun point letter => point = letter.toNat ∨ point = letter.toUpper.toNat) text word.toList

/-- What Python takes for white space: the code points with the Unicode property `White_Space`, and
the four separators from U+001C to U+001F. -/
def IsSpace (point : Nat) : Prop :=
  (9 ≤ point ∧ point ≤ 13) ∨ (28 ≤ point ∧ point ≤ 32) ∨ (0x2000 ≤ point ∧ point ≤ 0x200a) ∨
    point ∈ [0x85, 0xa0, 0x1680, 0x2028, 0x2029, 0x202f, 0x205f, 0x3000]

/-- `一時的...`, or the word `temporary` in any case with nothing, white space, `:`, `(` or `（` after
it. So `temporarily` is another category. -/
def IsTemporary (category : List Nat) : Prop :=
  points "一時的" <+: category ∨
    ∃ word rest, category = word ++ rest ∧ AnyCase "temporary" word ∧
      ∀ point, rest.head? = some point → IsSpace point ∨ point ∈ points ":(（"

/-- A resolved difference: `closed...` in any case. -/
def IsClosed (status : List Nat) : Prop := ∃ word rest, status = word ++ rest ∧ AnyCase "closed" word

def IsOpen (status : List Nat) : Prop := points "open" <+: status

/-- The digit with this value, ASCII or full-width. -/
def IsDigit (point value : Nat) : Prop :=
  value ≤ 9 ∧ (point = '0'.toNat + value ∨ point = '０'.toNat + value)

/-- The digits are a decimal numeral of the number. Zeros at the start do not change it. -/
def Spells (digits : List Nat) (number : Nat) : Prop :=
  ∃ values, List.Forall₂ IsDigit digits values ∧ values ≠ [] ∧ number = Nat.ofDigits 10 values.reverse

/-- No digit follows, so a numeral is never cut short. -/
def EndsNumeral (after : List Nat) : Prop := ∀ point value, after.head? = some point → ¬ IsDigit point value

/-- The issue field is `#N` and nothing else. -/
def IsIssue (text : List Nat) (number : Nat) : Prop :=
  ∃ digits, text = points "#" ++ digits ∧ Spells digits number

/-- `[A-Za-z0-9_]` -/
def IsWordPart (point : Nat) : Prop :=
  ('A'.toNat ≤ point ∧ point ≤ 'Z'.toNat) ∨ ('a'.toNat ≤ point ∧ point ≤ 'z'.toNat) ∨
    ('0'.toNat ≤ point ∧ point ≤ '9'.toNat) ∨ point = '_'.toNat

def marks : List (List Nat) := [points "#", points "issues/"]

/-- Somewhere in the text stands `#N` or `issues/N`, with no ASCII letter, ASCII digit or `_` before it
and with the whole numeral. So `#3110` and `x#311` do not refer to #311. -/
def RefersTo (text : List Nat) (number : Nat) : Prop :=
  ∃ before mark digits after, text = before ++ mark ++ digits ++ after ∧ mark ∈ marks ∧
    (∀ point, before.getLast? = some point → ¬ IsWordPart point) ∧ Spells digits number ∧ EndsNumeral after

/-- The number that the check keeps of an issue. -/
def value (issue : IssueNumber) : Nat := Nat.ofDigits 10 (issue.digits.val.map (·.val)).reverse

/-- What the check sees of a temporary entry when `earlier` are the issues and topics of the temporary
entries before it. -/
def seen {Key : Type} [DecidableEq Key] (earlier : List Key) (is_open : Bool) (key : Option Key) :
    Temporary :=
  { is_open, names_issue := key.isSome, is_repeated := decide (∃ known ∈ key, known ∈ earlier) }

end PekkoDifferences.Spec
