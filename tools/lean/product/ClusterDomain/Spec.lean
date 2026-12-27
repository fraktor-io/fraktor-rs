/- The rules of `crates/cluster/domain/specs/interface/member_status_contract.qnt` and
`app_version_contract.qnt`, with the lines of Apache Pekko v2.0.0 that each of them translates. -/
import ClusterDomain.Types

namespace ClusterDomain.Spec

open Aeneas.Std fraktor_cluster_domain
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
def notUpNumber : Nat := 2147483647

/-- `upNumber` (`Member.scala:121`). -/
def upNumber : Option U32 → Nat
  | none => notUpNumber
  | some number => number.val

/-- When a member came up: later than every number for a member that is not up. -/
def rise : Option U32 → WithTop Nat
  | none => ⊤
  | some number => (number.val : WithTop Nat)

/-- `olderInOneDataCenter`: the member that came up earlier is older, and the lower address decides
between two that came up together (`Member.scala:88-91`). -/
def Older (mine theirs : Option U32) (address : Ordering) : Prop :=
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

end ClusterDomain.Spec
