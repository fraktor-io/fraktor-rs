/-! What `Config.withFallback` hides, stated on whole paths. `Deploy.withFallback` layers two
configurations with it (`Deployer.scala:112`, Pekko v2.0.0). Two objects at one path are merged key by
key, as `objectWithFallback` of `crates/actor/kernel/specs/interface/deploy_fallback_contract.qnt` does.
Any other value of the preferred configuration is taken whole. -/

namespace DeploySetting.ShadowingSpec

/-- What a configuration holds at a path: an object, or any other value. -/
inductive Held where
  | value
  | object
  deriving DecidableEq

/-- A configuration value. An object maps each key to what it holds, `none` for a key it lacks. -/
inductive Conf where
  | value : Conf
  | object : (String → Option Conf) → Conf

/-- What the object with these entries holds at a path. The empty path is the object itself. -/
def heldAt (entries : String → Option Conf) : List String → Option Held
  | [] => some .object
  | key :: rest =>
    match entries key with
    | none => none
    | some .value => if rest = [] then some .value else none
    | some (.object inner) => heldAt inner rest

/-- What a configuration holds at `at_`, a prefix of the path of a setting it holds: an object above
the setting, and at the end what the setting is. -/
def heldOnWay (path at_ : List String) (isObject : Bool) : Held :=
  if at_ = path ∧ isObject = false then .value else .object

/-- The fallback's setting at `path` is hidden when, somewhere on its way, the preferred
configuration holds something and the two are not both objects. -/
def Hides (preferred : String → Option Conf) (path : List String) (isObject : Bool) : Prop :=
  ∃ at_, at_ ≠ [] ∧ at_ <+: path ∧ ∃ held, heldAt preferred at_ = some held ∧
    ¬(held = .object ∧ heldOnWay path at_ isObject = .object)

end DeploySetting.ShadowingSpec
