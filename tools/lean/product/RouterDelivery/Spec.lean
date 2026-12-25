/-
Pure judgments of consistent-hashing and tail-chopping routers, translated from
`crates/actor/bundle/specs/interface/consistent_hashing_router_contract.qnt` and
`crates/actor/bundle/specs/interface/tail_chopping_router_contract.qnt` (#1254).
-/

namespace RouterDelivery.Spec

/-- `effectiveVirtualNodesFactor(configured, defaultFactor)`. -/
def effectiveVirtualNodesFactor (configured defaultFactor : Nat) : Nat :=
  if configured = 0 then defaultFactor else configured

/-- `clockwiseIndex(ringLen, searchPos)` returning `none` for an empty ring,
`some searchPos` when `searchPos < ringLen`, and wrapping to `some 0` otherwise. -/
def clockwiseIndex (ringLen searchPos : Nat) : Option Nat :=
  if ringLen = 0 then none
  else if searchPos < ringLen then some searchPos
  else some 0

/-- `shouldArmNextInterval(routeeCount, nextIndex, completed)`. -/
def shouldArmNextInterval (routeeCount nextIndex : Nat) (completed : Bool) : Bool :=
  if completed then false else decide (nextIndex < routeeCount)

end RouterDelivery.Spec
