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

/-- A configuration object represented by the shape stored at each non-empty path.
A plain path function avoids reflexive inductives so independent verified kernels accept the model
without restricting the tree depth or key space. -/
abbrev ConfEntries := List String → Option Held

/-- The child object beneath `key` in a path-indexed configuration. -/
def subEntries (entries : ConfEntries) (key : String) : ConfEntries :=
  fun rest => entries (key :: rest)

/-- What the object with these entries holds at a path. The empty path is the object itself.
Keys beneath a non-object or missing entry are unreachable, matching a hierarchical object tree. -/
def heldAt (entries : ConfEntries) : List String → Option Held
  | [] => some .object
  | key :: rest =>
    match entries [key] with
    | none => none
    | some .value => if rest = [] then some .value else none
    | some .object => heldAt (subEntries entries key) rest

/-- What a configuration holds at `at_`, a prefix of the path of a setting it holds: an object above
the setting, and at the end what the setting is. -/
def heldOnWay (path at_ : List String) (isObject : Bool) : Held :=
  if at_ = path ∧ isObject = false then .value else .object

/-- The fallback's setting at `path` is hidden when, somewhere on its way, the preferred
configuration holds something and the two are not both objects. -/
def Hides (preferred : ConfEntries) (path : List String) (isObject : Bool) : Prop :=
  ∃ at_, at_ ≠ [] ∧ at_ <+: path ∧ ∃ held, heldAt preferred at_ = some held ∧
    ¬(held = .object ∧ heldOnWay path at_ isObject = .object)

end DeploySetting.ShadowingSpec
