/-! The kind-by-kind rule of `RouterConfig.withFallback`, translated from `verdict` in
`crates/actor/kernel/specs/interface/deploy_fallback_contract.qnt` (#1358). The `.qnt` names the Pekko v2.0.0 lines:
`RouterConfig.scala:94, 114-133, 373`, `Balancing.scala:151-165` and
`ConsistentHashing.scala:357-361, 427-431`. -/

namespace RouterFallback.Spec

/-- The `kind` of a router in `deploy_fallback_contract.qnt`. -/
inductive Kind | none | pool | balancingPool | chPool | fromConfig | group | chGroup | custom
  deriving DecidableEq, Repr

/-- What `verdict` returns in `deploy_fallback_contract.qnt`. -/
inductive Verdict | takeFallback | keepPreferred | fillUnset | fillStrategy | fillUnsetAndHash | takeHash | refuse
  deriving DecidableEq, Repr

/-- `isPool` of `deploy_fallback_contract.qnt`. -/
def isPool : Kind → Bool
  | .pool | .balancingPool | .chPool | .fromConfig => true
  | _ => false

/-- `verdict` of `deploy_fallback_contract.qnt`. -/
def verdict (preferred fallback : Kind) : Verdict :=
  match preferred with
  | .none => .takeFallback
  | .pool => if isPool fallback then .fillUnset else .keepPreferred
  | .balancingPool => if isPool fallback then .fillStrategy else .keepPreferred
  | .chPool =>
    match fallback with
    | .none => .keepPreferred
    | .fromConfig => .fillUnset
    | .chPool => .fillUnsetAndHash
    | _ => .refuse
  | .chGroup =>
    match fallback with
    | .none | .fromConfig => .keepPreferred
    | .chGroup => .takeHash
    | _ => .refuse
  | .fromConfig | .group | .custom => .keepPreferred

/-- Negative control: a balancing pool takes the resizer as the other pools do, which
`Balancing.scala:151-165` does not. -/
def mutantBalancingTakesResizer (preferred fallback : Kind) : Verdict :=
  match preferred with
  | .balancingPool => if isPool fallback then .fillUnset else .keepPreferred
  | _ => verdict preferred fallback

end RouterFallback.Spec
