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

/-- A router of Pekko as `withFallback` sees it: one of the `Kind`s, or a `RemoteRouterConfig` around a local pool
of a kind (`remote/src/main/scala/org/apache/pekko/remote/routing/RemoteRouterConfig.scala:47`). -/
inductive Router | plain (kind : Kind) | remote (localKind : Kind)
  deriving DecidableEq, Repr

/-- `preferred.withFallback(fallback)`, read from Pekko v2.0.0. A `RemoteRouterConfig` layers its local pool over the
local pool of another one (`RemoteRouterConfig.scala:90-91`), and over any other router itself (`:92`). The other
routers match on the type of the fallback, and a `RemoteRouterConfig` is a `Pool` (`:47`) and none of `FromConfig`,
`NoRouter`, `ConsistentHashingPool` and `ConsistentHashingGroup` (`RouterConfig.scala:120-121`,
`ConsistentHashing.scala:357-361, 427-431`). -/
def withFallback : Router → Router → Verdict
  | .remote preferred, .remote fallback => verdict preferred fallback
  | .remote preferred, .plain fallback => verdict preferred fallback
  | .plain preferred, .plain fallback => verdict preferred fallback
  | .plain preferred, .remote _ => verdict preferred .pool

/-- Negative control: every router looks through a `RemoteRouterConfig` at its local pool. -/
def mutantLooksThroughRemote : Router → Router → Verdict
  | .plain preferred, .remote fallback => verdict preferred fallback
  | preferred, fallback => withFallback preferred fallback

/-- Negative control: a `RemoteRouterConfig` takes another one as an ordinary pool. -/
def mutantRemoteSeesAPool : Router → Router → Verdict
  | .remote preferred, .remote _ => verdict preferred .pool
  | preferred, fallback => withFallback preferred fallback

/-- Negative control: a balancing pool takes the resizer as the other pools do, which
`Balancing.scala:151-165` does not. -/
def mutantBalancingTakesResizer (preferred fallback : Kind) : Verdict :=
  match preferred with
  | .balancingPool => if isPool fallback then .fillUnset else .keepPreferred
  | _ => verdict preferred fallback

end RouterFallback.Spec
