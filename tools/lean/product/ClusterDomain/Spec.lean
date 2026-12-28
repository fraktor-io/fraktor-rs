/- The rules of `crates/cluster/kernel-domain/specs/interface/member_status_contract.qnt` and
`app_version_contract.qnt`, with the lines of Apache Pekko v2.0.0 that each of them translates. -/
import ClusterDomain.Types
import Mathlib.Data.List.DropRight

namespace ClusterDomain.Spec

open Aeneas.Std fraktor_cluster_kernel_domain
open member.member_status

deriving instance DecidableEq for MemberStatus

/-- `allowedTransitions` (`Member.scala:301-311`). -/
def allowedTransitions : MemberStatus → List MemberStatus
  | .Joining => [.WeaklyUp, .Up, .Leaving, .Down, .Removed]
  | .WeaklyUp => [.Up, .Leaving, .Down, .Removed]
  | .Up => [.Leaving, .Down, .Removed, .PreparingForShutdown]
  | .Leaving => [.Exiting, .Down, .Removed]
  | .Down => [.Removed]
  | .Exiting => [.Removed, .Down]
  | .PreparingForShutdown => [.ReadyForShutdown, .Removed, .Leaving, .Down]
  | .ReadyForShutdown => [.Removed, .Leaving, .Down]
  | .Removed => []

/-- `firstWins`: whether `highestPriorityOf` returns its first member, for two different statuses
(`Member.scala:211-223`). The cases are in the order of the source. -/
def firstWins (a b : MemberStatus) : Bool :=
  if a = .Removed then true
  else if b = .Removed then false
  else if a = .ReadyForShutdown then true
  else if b = .ReadyForShutdown then false
  else if a = .Down then true
  else if b = .Down then false
  else if a = .Exiting then true
  else if b = .Exiting then false
  else if a = .Leaving then true
  else if b = .Leaving then false
  else if a = .Joining then false
  else if b = .Joining then true
  else if a = .WeaklyUp then false
  else if b = .WeaklyUp then true
  else decide (a = .PreparingForShutdown)

/-- `NOT_UP_NUMBER`: the number of a member that is not up is `Int.MaxValue` (`Member.scala:121`). -/
def notUpNumber : Int := 2147483647

/-- `upNumber` (`Member.scala:121`). -/
def upNumber : Option I32 → Int
  | none => notUpNumber
  | some number => number.val

/-- When a member came up: later than every number for a member that is not up. -/
def rise : Option I32 → WithTop Int
  | none => ⊤
  | some number => (number.val : WithTop Int)

/-- `olderInOneDataCenter`: the member that came up earlier is older, and the lower address decides
between two that came up together (`Member.scala:88-91`). -/
def Older (mine theirs : Option I32) (address : Ordering) : Prop :=
  rise mine < rise theirs ∨ (rise mine = rise theirs ∧ address = .lt)

/-- `ordered`: the address decides, and then the uid as a signed integer (`Member.scala:352-356`). -/
def nodeOrder (address : Ordering) (mine theirs : Int) : Ordering :=
  address.then (compare mine theirs)

/-- `String.compareTo` on UTF-16 code units (`Version.scala:177`). -/
def orderUnits : List U16 → List U16 → Ordering
  | [], [] => .eq
  | [], _ :: _ => .lt
  | _ :: _, [] => .gt
  | a :: ls, b :: rs => (compare a.val b.val).then (orderUnits ls rs)

/-- What follows the numbers: a version without it is newer than one with it
(`Version.scala:172-177`). -/
def orderRest (a b : List U16) : Ordering :=
  match a, b with
  | [], _ :: _ => .gt
  | _ :: _, [] => .lt
  | a, b => orderUnits a b

/-- The difference of two numbers as a Java `Int`, which wraps (`Version.scala:163`). -/
def gap (a b : I32) : Int := (a.val - b.val).bmod (2 ^ 32)

/-- The sign of the first difference that is not zero (`Version.scala:162-171`). -/
def orderNumbers (gaps : List Int) : Ordering :=
  gaps.foldr (fun difference later => (compare difference 0).then later) .eq

/-- The character `.`. -/
def dot : U16 := 46#u16

/-- The character `+`. -/
def plus : U16 := 43#u16

/-- The character `-`. -/
def minus : U16 := 45#u16

/-- The zero of every run of decimal digits (general category `Nd`) of the Basic Multilingual Plane. A
Java `char` is one UTF-16 code unit, so `Char.isDigit` and `String.toInt` know no others. -/
def digitZeros : List Nat :=
  [0x0030, 0x0660, 0x06F0, 0x07C0, 0x0966, 0x09E6, 0x0A66, 0x0AE6, 0x0B66, 0x0BE6, 0x0C66, 0x0CE6,
    0x0D66, 0x0DE6, 0x0E50, 0x0ED0, 0x0F20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946, 0x19D0, 0x1A80,
    0x1A90, 0x1B50, 0x1BB0, 0x1C40, 0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0, 0xA9F0, 0xAA50, 0xABF0,
    0xFF10]

/-- The digit that a character stands for, or `none` where `Char.isDigit` is false
(`Version.scala:77`, `:119`). -/
def digit (unit : U16) : Option Nat :=
  (digitZeros.find? fun base => decide (base ≤ unit.val ∧ unit.val < base + 10)).map (unit.val - ·)

/-- The number that digits make, the first one being the highest. -/
def decimal (digits : List Nat) : Nat := digits.foldl (fun number next => 10 * number + next) 0

/-- The number of one or more digits after a sign, when it is an integer of 32 bits. -/
def signedNumber (sign : Int) (digits : List U16) : Option Int :=
  if digits = [] then none
  else
    match digits.mapM digit with
    | none => none
    | some values =>
      let number := sign * decimal values
      if -2 ^ 31 ≤ number ∧ number < 2 ^ 31 then some number else none

/-- `String.toInt`: an optional sign and one or more digits that make an integer of 32 bits
(`Version.scala:70-72`, `:84`, `:121`). -/
def toInt (text : List U16) : Option Int :=
  if text.head? = some minus then signedNumber (-1) text.tail
  else if text.head? = some plus then signedNumber 1 text.tail
  else signedNumber 1 text

/-- The number at the start of the last part, and what follows the first `-` or `+`
(`parseLastPart`, `Version.scala:57-74`). -/
def lastPart (part : List U16) : Option (Int × List U16) :=
  if part = [] then some (0, part)
  else
    (toInt (part.takeWhile fun unit => unit != minus && unit != plus)).map
      (·, (part.dropWhile fun unit => unit != minus && unit != plus).tail)

/-- `s.charAt(0).isDigit` for a text that is not empty (`Version.scala:78`, `:119`). -/
def startsWithDigit (text : List U16) : Bool := text.head?.any fun unit => (digit unit).isSome

/-- The count of commits before the first `-` in the format of `sbt-dynver`, or zero and the whole text
(`parseDynverPart`, `Version.scala:76-92`). -/
def dynverPart (text : List U16) : Int × List U16 :=
  if startsWithDigit text ∧ minus ∈ text then
    match toInt (text.takeWhile (· != minus)) with
    | some commits => (commits, (text.dropWhile (· != minus)).tail)
    | none => (0, text)
  else (0, text)

/-- `parseLastParts` (`Version.scala:94-103`). -/
def lastParts (part : List U16) : Option (Int × Int × List U16) :=
  (lastPart part).map fun (number, rest) => (number, dynverPart rest)

/-- `String.split('.')`: a text without a dot is its only part, and otherwise empty parts at the end do not
count (`Version.scala:108`). -/
def segments (text : List U16) : List (List U16) :=
  if dot ∈ text then (text.splitOn dot).rdropWhile (· = []) else [text]

/-- What a version means: its numbers as integers and the text after them (`Version.scala:50-51`). -/
structure Meaning where
  first : Int
  second : Int
  third : Int
  fourth : Int
  rest : List U16
  deriving DecidableEq

/-- A text without a dot (`Version.scala:111-129`). -/
def onlyPart (part : List U16) : Meaning :=
  match startsWithDigit part, toInt part with
  | true, some number => ⟨number, 0, 0, 0, []⟩
  | _, _ => ⟨0, 0, 0, 0, part⟩

/-- `parse` (`Version.scala:105-152`). A refused number is the `NumberFormatException` of `toInt`. -/
def parse (text : List U16) :
    core.result.Result Meaning app_version.app_version_error.AppVersionError :=
  match segments text with
  | [part] => if part = [] then .Err .Empty else .Ok (onlyPart part)
  | [first, last] =>
    match toInt first, lastParts last with
    | some first, some (second, third, rest) => .Ok ⟨first, second, third, 0, rest⟩
    | _, _ => .Err .InvalidNumber
  | [first, second, last] =>
    match toInt first, toInt second, lastParts last with
    | some first, some second, some (third, fourth, rest) => .Ok ⟨first, second, third, fourth, rest⟩
    | _, _, _ => .Err .InvalidNumber
  | _ => .Err .UnsupportedParts

/-- The same version with machine integers read as integers. -/
def meaning (parts : app_version.version_parts.VersionParts) : Meaning :=
  ⟨parts.first.val, parts.second.val, parts.third.val, parts.fourth.val, parts.rest.val⟩

/-- `DcRolePrefix` (`ClusterSettings.scala:37`). -/
def dcRolePrefix : String := "dc-"

/-- `role.startsWith(DcRolePrefix)`, for which the settings refuse a configured role
(`ClusterSettings.scala:163-169`). -/
def Reserved (role : String) : Prop := dcRolePrefix.toList <+: role.toList

end ClusterDomain.Spec
