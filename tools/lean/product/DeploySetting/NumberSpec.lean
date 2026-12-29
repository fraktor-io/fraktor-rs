import Mathlib.Data.Int.Notation
import Mathlib.Data.List.Basic

/-! When two numbers of a configuration are the same, translated from `sameScalar` of
`crates/actor/kernel/specs/interface/deploy_equality_contract.qnt` (#3667).

`Deploy.equals` compares two `Config`s (`Deployer.scala:146-156`, Pekko v2.0.0). What `Config.equals` answers for two
numbers was observed on the published `com.typesafe:config:1.4.9` jar:

| `a = ` | `a = ` | equal | here |
|---|---|---|---|
| `1.50` | `1.5` | yes | one value |
| `9007199254740993` | `9007199254740992.0` | no | `value` of an integer is exact |
| `9223372036854775807` | `9.223372036854775808e18` | yes | `held` |
| `1e19` | `9223372036854775807` | no | `held` changes one number only |
| a double that is no number | itself | no | `Same` |
| `2` | `"2"` | no | `Verdict` |

The bits of a double are read by the definition of the binary64 format in IEEE 754. -/

namespace DeploySetting.NumberSpec

/-- A number as a configuration reads it. -/
inductive Number where
  | integer (n : Int)
  | double (bits : Nat)

/-- What a number stands for. Every finite double and every integer is a multiple of `2 ^ (-1074)`, the
smallest positive double, so `units` counts those. -/
inductive Value where
  | nan
  | infinity (negative : Bool)
  | finite (units : Int)

/-- How many units one is. -/
def one : Nat := 2 ^ 1074

/-- The units of a finite double without its sign: 11 exponent bits over 52 fraction bits. The exponent zero marks
zero and the subnormal numbers, which have no leading one and the scale of the exponent 1. -/
def units (magnitude : Nat) : Nat :=
  if magnitude / 2 ^ 52 = 0 then magnitude % 2 ^ 52
  else (2 ^ 52 + magnitude % 2 ^ 52) * 2 ^ (magnitude / 2 ^ 52 - 1)

/-- The number that 64 bits stand for. The exponent 2047 marks the infinities, and with a fraction no number. -/
def ofBits (bits : Nat) : Value :=
  let negative := decide (2 ^ 63 ≤ bits)
  let magnitude := bits % 2 ^ 63
  if magnitude < 2047 * 2 ^ 52 then
    .finite (if negative then -(units magnitude : Int) else units magnitude)
  else if magnitude = 2047 * 2 ^ 52 then .infinity negative
  else .nan

def value : Number → Value
  | .integer n => .finite (n * one)
  | .double bits => ofBits bits

/-- What the configuration keeps of a value. The double `2 ^ 63` becomes the largest integer of 64 bits, whose own
double it is. -/
def held : Value → Value
  | .finite units => .finite (if units = 2 ^ 63 * one then (2 ^ 63 - 1) * one else units)
  | value => value

/-- Two numbers are the same when the configuration keeps the same of both. What is no number is the same as
nothing. -/
def Same (left right : Number) : Prop :=
  held (value left) = held (value right) ∧ value left ≠ .nan

/-- How two settings compare, each a number or, with `none`, a text. -/
inductive Verdict where
  | equal
  | different
  | byText
deriving DecidableEq

/-- The verdict on two settings. Only two texts leave it to their characters. -/
def Decides (left right : Option Number) (verdict : Verdict) : Prop :=
  (verdict = .equal ↔ ∃ l r, left = some l ∧ right = some r ∧ Same l r) ∧
  (verdict = .byText ↔ left = none ∧ right = none)

/-- A number of a configuration starts with a digit or a minus sign. The jar reads `.5`, `+1` and `NaN` as no
number. -/
def StartsNumber (spelling : List Nat) : Prop :=
  ∃ first, spelling.head? = some first ∧ (first = 45 ∨ 48 ≤ first ∧ first ≤ 57)

/-- A `.`, an `e` or an `E` makes it a double. -/
def MarksDecimal (spelling : List Nat) : Prop :=
  ∃ byte ∈ spelling, byte = 46 ∨ byte = 101 ∨ byte = 69

end DeploySetting.NumberSpec
