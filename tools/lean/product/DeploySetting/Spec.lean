/-! The member rules of `Deploy.withFallback`, translated from `givenOr`, `configWithFallback` and the
invariant `givenSettingsWin` of `crates/actor/kernel/specs/interface/deploy_fallback_contract.qnt` (#1358). The `.qnt`
names the Pekko v2.0.0 lines: `Deployer.scala:109-117` (`withFallback`), `Deployer.scala:29-30`
(`NoDispatcherGiven`, `NoMailboxGiven` are the empty string) and `Deployer.scala:203, 214`
(`LocalScope` keeps itself, `NoScopeGiven` gives the fallback). A scope that is given decides itself
(`scopeWithFallback`, `givenScopeDecides`); only the unset scope falls through this rule (#2501). -/

namespace DeploySetting.Spec

/-- `givenOr` of `deploy_fallback_contract.qnt`: a dispatcher or mailbox the deployment gives wins; the empty
string, which is unset, gives the fallback. -/
def givenOr (preferred fallback : String) : String :=
  if preferred = "" then fallback else preferred

/-- `configWithFallback` of `deploy_fallback_contract.qnt`, at one key: the value of the preferred
configuration when it holds the key, the fallback's otherwise. `none` is a key the configuration
does not hold. -/
def configWithFallback {α : Type} (preferred fallback : Option α) : Option α :=
  match preferred with
  | some value => some value
  | none => fallback

/-- `givenSettingsWin` of `deploy_fallback_contract.qnt` for a dispatcher or mailbox: after a layering,
the value is the given one when the deployment gives one, and the one before otherwise. -/
def givenNameWins (deployed prior layered : String) : Prop :=
  layered = (if deployed ≠ "" then deployed else prior)

/-- `givenSettingsWin` of `deploy_fallback_contract.qnt` for one configuration key: a key the deployment holds
has its value, and a key only the props held keeps theirs. -/
def givenKeyWins {α : Type} (deployed prior layered : Option α) : Prop :=
  (∀ v, deployed = some v → layered = some v) ∧ (deployed = none → layered = prior)

/-- `objectWithFallback` of `deploy_fallback_contract.qnt`: at a key whose value is an object, two objects are
layered by `layer` (key by key in the `.qnt`), and otherwise the object held wins. -/
def objWithFallback {α : Type} (layer : α → α → α) (preferred fallback : Option α) : Option α :=
  match preferred, fallback with
  | some mine, some theirs => some (layer mine theirs)
  | some mine, none => some mine
  | none, fallback => fallback

/-- Negative control: the preferred object is taken whole, the replay's `nested_whole` mutant. -/
def mutantWholeObject {α : Type} (preferred fallback : Option α) : Option α :=
  match preferred with
  | some mine => some mine
  | none => fallback

/-- Negative control: an empty name replaces the props' name, the `empty_name_overrides` mutant of
the replay. -/
def mutantEmptyNameOverrides (preferred _fallback : String) : String :=
  preferred

end DeploySetting.Spec
