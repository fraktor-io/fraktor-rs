import HeavyQueueGuard
import Aeneas
/-
ActorSystem name validation predicate translated from the Quint model
`crates/fraktor-actor/specs/actor_system_name.qnt` (GAP-LC-003, #132),
which is checked by Quint Verify and replayed against `ActorSystem::try_new`
(`crates/fraktor-actor-kernel/src/kernel/actor/actor_system/invalid_actor_system_name_exception.rs`)
by `crates/fraktor-actor/tests/actor_system_name_mbt_test.rs`.

Upstream reference: Pekko v2.0.0
`actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:837-840` and
`actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:138-165`.

| `actor_system_name.qnt`         | here                      |
|---------------------------------|---------------------------|
| `CharClass`                     | `CharClass`               |
| `isLeadingAllowed`              | `isLeadingAllowed`        |
| `isInnerAllowed`                | `isInnerAllowed`          |
| `isValidSystemName`             | `isValidSystemName`       |
| `emptyAlwaysRejected`           | `empty_rejected`          |
| `leadingSymbolAlwaysRejected`   | `leading_hyphen_rejected`, `leading_underscore_rejected` |
| `invalidInnerAlwaysRejected`    | `invalid_inner_rejected`  |
| `validAlwaysAccepted`           | `valid_single_accepted`, `valid_iff_head_alnum_and_tail_inner` |
-/

namespace ActorSystemName.Spec

open Aeneas.Std

inductive CharClass where
  | asciiAlnum
  | hyphen
  | underscore
  | other
  deriving DecidableEq, Repr

def isLeadingAllowed : CharClass → Bool
  | .asciiAlnum => true
  | .hyphen => false
  | .underscore => false
  | .other => false

def isInnerAllowed : CharClass → Bool
  | .asciiAlnum => true
  | .hyphen => true
  | .underscore => true
  | .other => false

def isValidSystemName : List CharClass → Bool
  | [] => false
  | first :: rest => isLeadingAllowed first && rest.all isInnerAllowed

def isAsciiAlnum (c : Char) : Bool :=
  ('a' ≤ c && c ≤ 'z') || ('A' ≤ c && c ≤ 'Z') || ('0' ≤ c && c ≤ '9')

def classifyChar (c : Char) : CharClass :=
  if isAsciiAlnum c then .asciiAlnum
  else if c == '-' then .hyphen
  else if c == '_' then .underscore
  else .other

/-- Mirrors `InvalidActorSystemNameException::check` in
`crates/fraktor-actor-kernel/src/kernel/actor/actor_system/invalid_actor_system_name_exception.rs`. -/
def rustCheckChars : List Char → Bool
  | [] => false
  | first :: rest =>
      isAsciiAlnum first && rest.all (fun c => isAsciiAlnum c || c == '-' || c == '_')

def isAsciiAlnumByte (b : U8) : Bool :=
  decide ((97 ≤ b.val ∧ b.val ≤ 122) ∨ (65 ≤ b.val ∧ b.val ≤ 90) ∨ (48 ≤ b.val ∧ b.val ≤ 57))

def classifyByte (b : U8) : CharClass :=
  if isAsciiAlnumByte b then .asciiAlnum
  else if b.val = 45 then .hyphen
  else if b.val = 95 then .underscore
  else .other

end ActorSystemName.Spec
