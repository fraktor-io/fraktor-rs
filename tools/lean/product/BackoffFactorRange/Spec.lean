import Mathlib.Algebra.Order.Field.Rat

/-! Which numbers are a random factor or an exponential backoff factor, translated from
`crates/actor/kernel/specs/interface/backoff_options_contract.qnt` and
`crates/actor/kernel/specs/interface/circuit_breaker_factors_contract.qnt` (#3040):

| `backoff_options_contract.qnt` | here |
|---|---|
| `Factor`, a number on each side of each bound | `Double`, every number |
| `isAtMost` | `Double.IsAtMost` |
| `isInUnitInterval`, `isNumberFromZeroToOne` | `Double.IsInUnitInterval` |
| `mutantExcludesOne` | `mutantExcludesOneAsRandomFactor` |
| `mutantRefusesMinusZero` | `mutantRefusesMinusZero` |
| `mutantAcceptsNotANumber` | `mutantAcceptsNotANumberAsRandomFactor` |

| `circuit_breaker_factors_contract.qnt` | here |
|---|---|
| `isAtMost(One, f.exponentialBackoff)` in `constructed`, `isNumberFromOneUpwards` | `Double.IsFromOneUpwards` |
| `isInUnitInterval(f.random)` in `constructed` | `Double.IsInUnitInterval` |
| `mutantExcludesOne` | `mutantExcludesOne` |
| `mutantRefusesInfinity` | `mutantRefusesInfinity` |
| `mutantAcceptsNotANumber` | `mutantAcceptsNotANumber` |
-/

namespace BackoffFactorRange.Spec

/-- A number of the IEEE 754 binary64 format. -/
inductive Double where
  | nan
  | infinity (negative : Bool)
  | finite (value : ℚ)

namespace Double

/-- The number that 64 bits stand for in the binary64 format: 1 sign bit, 11 exponent bits and 52
fraction bits. A zero exponent marks zero and the subnormal numbers, which have no leading one and
the scale of exponent 1. An exponent of 2047 marks the infinities and NaN. -/
def ofBits (bits : Nat) : Double :=
  let negative := bits / 2 ^ 63 % 2 = 1
  let exponent := bits / 2 ^ 52 % 2 ^ 11
  let fraction := bits % 2 ^ 52
  if exponent = 2047 then if fraction = 0 then .infinity negative else .nan
  else
    let significand := if exponent = 0 then fraction else 2 ^ 52 + fraction
    let magnitude : ℚ := (significand * 2 ^ max exponent 1 : Nat) / 2 ^ 1075
    .finite (if negative then -magnitude else magnitude)

/-- `a <= b`, which is false when one of them is NaN. -/
def IsAtMost : Double → Double → Prop
  | .nan, _ => False
  | _, .nan => False
  | .infinity true, _ => True
  | _, .infinity false => True
  | .finite a, .finite b => a ≤ b
  | _, _ => False

def IsInUnitInterval (factor : Double) : Prop :=
  IsAtMost (.finite 0) factor ∧ IsAtMost factor (.finite 1)

/-- No bound is above, so the positive infinity belongs to these numbers. -/
def IsFromOneUpwards (factor : Double) : Prop :=
  IsAtMost (.finite 1) factor

end Double

/-- A random factor has to be below `1.0`, whose bits are `0x3FF0000000000000`. -/
def mutantExcludesOneAsRandomFactor (bits : Nat) : Bool :=
  bits < 0x3FF0000000000000 ∨ bits = 0x8000000000000000

/-- The sign of `-0.0` counts. -/
def mutantRefusesMinusZero (bits : Nat) : Bool := bits ≤ 0x3FF0000000000000

open Classical in
/-- A random factor passes when it is neither below `0.0` nor above `1.0`. -/
noncomputable def mutantAcceptsNotANumberAsRandomFactor (bits : Nat) : Bool :=
  Double.ofBits bits = .nan ∨ (Double.ofBits bits).IsInUnitInterval

/-- An exponential backoff factor has to be above `1.0`. -/
def mutantExcludesOne (bits : Nat) : Bool :=
  0x3FF0000000000000 < bits ∧ bits ≤ 0x7FF0000000000000

/-- An exponential backoff factor has to be finite. -/
def mutantRefusesInfinity (bits : Nat) : Bool :=
  0x3FF0000000000000 ≤ bits ∧ bits < 0x7FF0000000000000

open Classical in
/-- An exponential backoff factor passes when it is not below `1.0`. -/
noncomputable def mutantAcceptsNotANumber (bits : Nat) : Bool :=
  Double.ofBits bits = .nan ∨ (Double.ofBits bits).IsFromOneUpwards

end BackoffFactorRange.Spec
