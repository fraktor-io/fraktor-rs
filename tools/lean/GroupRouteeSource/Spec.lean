import HeavyQueueGuard
/-
The routee-source selection of the typed group router, translated from the Quint model
`crates/fraktor-actor-typed/specs/typed_group_router.qnt` (#134), which is checked by Quint Verify
and replayed against the Rust code by
`crates/fraktor-testkit-typed/tests/typed_group_router_mbt_test.rs`. The model names Pekko v2.0.0
`actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/routing/GroupRouterImpl.scala:80-128`.
-/

namespace GroupRouteeSource.Spec

inductive Source where
  | LocalReachable
  | AllReachable
  | AllInstances
  deriving DecidableEq, Repr

/-- `selectSource(preferLocalRoutees, hasLocalReachable, hasAnyReachable, allowUnreachableFallback)`. -/
def selectSource
    (preferLocalRoutees hasLocalReachable hasAnyReachable allowUnreachableFallback : Bool) : Source :=
  if hasAnyReachable then
    if preferLocalRoutees && hasLocalReachable then Source.LocalReachable
    else Source.AllReachable
  else if allowUnreachableFallback then
    Source.AllInstances
  else
    Source.AllReachable

end GroupRouteeSource.Spec
