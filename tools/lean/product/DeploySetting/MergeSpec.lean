/-! What a stack of values of one key is worth once its substitutions are resolved. `Deploy.withFallback`
layers configurations with `Config.withFallback` (`Deployer.scala:112`, Pekko v2.0.0). The rules of a
merge are those of `HOCON.md:186-238` (duplicate keys and object merging) and `HOCON.md:630-634`
(an undefined optional substitution leaves the value below it) of `config` v1.4.9. -/

namespace DeploySetting.MergeSpec

/-- What a key is worth. An object is told by its keys. -/
inductive Val where
  | undefined
  | scalar (id : Nat)
  | object (keys : List String)

/-- `upper` over `lower`: two objects are joined, and nothing passes any other defined value. -/
def over : Val → Val → Val
  | .undefined, lower => lower
  | .scalar id, _ => .scalar id
  | .object keys, .object more => .object (keys ++ more)
  | .object keys, _ => .object keys

/-- The worth of a stack, the highest value first. -/
def worth (stack : List Val) : Val := stack.foldr over .undefined

/-- A value as it was written. -/
inductive Layer where
  | scalar
  | object
  | substitution
  deriving DecidableEq

/-- What a written value may become. A substitution may become anything, nothing too. -/
def Becomes : Layer → Val → Prop
  | .scalar, v => ∃ id, v = .scalar id
  | .object, v => ∃ keys, v = .object keys
  | .substitution, _ => True

/-- `vals` is one resolution of `stack`, layer by layer. -/
def Resolves : List Layer → List Val → Prop
  | [], [] => True
  | layer :: stack, val :: vals => Becomes layer val ∧ Resolves stack vals
  | _, _ => False

/-- A stack hides every fallback when no resolution of its substitutions lets one through. -/
def HidesEveryFallback (stack : List Layer) : Prop :=
  ∀ vals, Resolves stack vals → ∀ fallback, worth (vals ++ [fallback]) = worth vals

end DeploySetting.MergeSpec
