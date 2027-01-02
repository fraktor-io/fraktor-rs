-- SPDX-License-Identifier: Apache-2.0
import PekkoDifferences.Types

/-! What `xtask pekko-differences` promises (#1827, #2164). It reads the tree once and keeps no state,
so no `.qnt` models it. The statements come from `docs/guides/porting-and-design.md` §8 and from the
rules that it points to, `docs/pekko-differences/README.md`: each difference has a file of its own
whose name matches `[a-z0-9][a-z0-9-]*\.yaml`, the seven fields are texts and only `pekko_source` and
`resolution_plan` may be empty, a temporary difference is open and names its issue as `#N`, a resolved
one is deleted, `api_visible` is only ever `false` and only on a difference that stays, and a ported
node has no open temporary difference.

Reading YAML, trimming a text, finding the issues in a text, and the messages are not extracted.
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

/-- The language of `#[0-9]+`. -/
def IsIssue (text : List IssueChar) : Prop :=
  ∃ digits, text = .Hash :: digits ∧ digits ≠ [] ∧ ∀ char ∈ digits, char = .Digit

/-- What the check sees of a temporary entry when `earlier` are the issues and topics of the temporary
entries before it. -/
def seen {Key : Type} [DecidableEq Key] (earlier : List Key) (is_open : Bool) (key : Option Key) :
    Temporary :=
  { is_open, names_issue := key.isSome, is_repeated := decide (∃ known ∈ key, known ∈ earlier) }

end PekkoDifferences.Spec
