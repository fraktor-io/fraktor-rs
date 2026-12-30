/-
When the provider of an actor system warns that a deployed router is ignored.

`crates/actor/kernel/specs/interface/actor_debug_settings_contract.qnt` is the source: `Settings` and
`warnings` below are its definitions of the same names, without the flag `unhandled`,
which has no part in the warning.

`Warns` follows the provider of Pekko v2.0.0
(`actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:677-685`): under the case
`NoRouter` of the `Props`, and with the flag on, it looks the path up and warns if the deployment that
it finds has another router than `NoRouter`. The definitions speak of routers and of an entry that may
be missing, not of the flags that the Rust code passes.
-/

namespace RouterDeclaration.Spec

/-- The two flags of `Settings` in the contract that a warning depends on. -/
structure Settings where
  misconfiguration : Bool
  logsWarnings : Bool

/-- `warnings` of the contract: the warnings for `actors` new actors of the same kind. -/
def warnings (settings : Settings) (inCode inConfig : Bool) (actors : Nat) : Nat :=
  if settings.misconfiguration ∧ settings.logsWarnings ∧ inConfig ∧ ¬ inCode then actors else 0

/-- `routerConfig` of `Props.deploy` or of a deployment, by all that the provider asks of it. -/
inductive RouterConfig where
  | noRouter
  | router

/-- The entry that `deployer.lookup(path)` finds names a router (`:679-680`). -/
inductive NamesRouter : Option RouterConfig → Prop where
  | entry : NamesRouter (some .router)

/-- The provider warns: `case NoRouter`, the flag, and a router in the entry (`:677-680`). -/
inductive Warns : Bool → RouterConfig → Option RouterConfig → Prop where
  | ignored {found : Option RouterConfig} : NamesRouter found → Warns true .noRouter found

/-- What the kernel tells the domain of the router of the `Props`. -/
def RouterConfig.isRouter : RouterConfig → Bool
  | .noRouter => false
  | .router => true

/-- What the kernel tells the domain of the entry of the deployer, which may be missing. -/
def foundRouter : Option RouterConfig → Bool
  | none => false
  | some config => config.isRouter

end RouterDeclaration.Spec
