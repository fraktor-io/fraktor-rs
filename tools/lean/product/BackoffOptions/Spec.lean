import Mathlib.Algebra.Order.Field.Rat

/-! When the options of a backoff supervisor are accepted, written from Apache Pekko v2.0.0
`actor/src/main/scala/org/apache/pekko/pattern/BackoffOptions.scala` (#3040). `props` of
`BackoffOnStopOptionsImpl` and of `BackoffOnFailureOptionsImpl` make the same checks:

| `BackoffOptions.scala` | here |
|---|---|
| `:452-453` `ManualReset`, `AutoReset` | `Reset` |
| `:361`, `:415` `reset.getOrElse(AutoReset(minBackoff))` | `Options.backoffReset` |
| `:381`, `:428` `minBackoff > Duration.Zero` | `Options.MinPositive` |
| `:382`, `:429` `maxBackoff >= minBackoff` | `Options.MaxNotBelowMin` |
| `:383`, `:430` `0.0 <= randomFactor && randomFactor <= 1.0` | `Options.FactorInRange` |
| `:384-388`, `:431-435` `minBackoff <= resetBackoff && resetBackoff <= maxBackoff` | `Options.ResetInRange` |

A `require` throws at the first condition that does not hold, so a later one is reported only when
all earlier ones hold. Durations are counts of nanoseconds. -/

namespace BackoffOptions.Spec

/-- A number of the IEEE 754 binary64 format. -/
inductive Double where
  | nan
  | infinity
  | finite (value : ℚ)

/-- The number that 64 bits stand for in the binary64 format: 1 sign bit, 11 exponent bits and 52
fraction bits. A zero exponent marks zero and the subnormal numbers, which have no leading one and
the scale of exponent 1. An exponent of 2047 marks the infinities and NaN. -/
def Double.ofBits (bits : Nat) : Double :=
  let negative := bits / 2 ^ 63 % 2 = 1
  let exponent := bits / 2 ^ 52 % 2 ^ 11
  let fraction := bits % 2 ^ 52
  if exponent = 2047 then if fraction = 0 then .infinity else .nan
  else
    let significand := if exponent = 0 then fraction else 2 ^ 52 + fraction
    let magnitude : ℚ := (significand * 2 ^ max exponent 1 : Nat) / 2 ^ 1075
    .finite (if negative then -magnitude else magnitude)

/-- `0.0 <= x && x <= 1.0`. Every comparison with NaN is false, and no infinity lies between. -/
def Double.InUnitInterval : Double → Prop
  | .nan => False
  | .infinity => False
  | .finite value => 0 ≤ value ∧ value ≤ 1

inductive Reset where
  | manual
  | auto (resetBackoff : Nat)

structure Options where
  reset : Option Reset
  minBackoff : Nat
  maxBackoff : Nat
  randomFactor : Double

namespace Options

/-- The configured policy, or an automatic reset after the minimum backoff. -/
def backoffReset (o : Options) : Reset :=
  o.reset.getD (.auto o.minBackoff)

def MinPositive (o : Options) : Prop := 0 < o.minBackoff

def MaxNotBelowMin (o : Options) : Prop := o.minBackoff ≤ o.maxBackoff

def FactorInRange (o : Options) : Prop := o.randomFactor.InUnitInterval

/-- Only an automatic reset has a duration to check. -/
def ResetInRange (o : Options) : Prop :=
  ∀ resetBackoff, o.backoffReset = .auto resetBackoff →
    o.minBackoff ≤ resetBackoff ∧ resetBackoff ≤ o.maxBackoff

end Options

/-- What `props` does with the options. -/
inductive Outcome where
  | accepted (reset : Reset)
  | minBackoffRefused
  | maxBackoffRefused
  | randomFactorRefused
  | resetBackoffRefused (resetBackoff : Nat)

/-- The outcome that the order of the four `require` calls gives. -/
def Outcome.IsOf (o : Options) : Outcome → Prop
  | .minBackoffRefused => ¬o.MinPositive
  | .maxBackoffRefused => o.MinPositive ∧ ¬o.MaxNotBelowMin
  | .randomFactorRefused => o.MinPositive ∧ o.MaxNotBelowMin ∧ ¬o.FactorInRange
  | .resetBackoffRefused resetBackoff =>
    o.MinPositive ∧ o.MaxNotBelowMin ∧ o.FactorInRange ∧ ¬o.ResetInRange ∧
      o.backoffReset = .auto resetBackoff
  | .accepted reset =>
    o.MinPositive ∧ o.MaxNotBelowMin ∧ o.FactorInRange ∧ o.ResetInRange ∧ o.backoffReset = reset

open Classical in
/-- A check that looks at the random factor before the durations. -/
noncomputable def mutantFactorFirst (o : Options) : Outcome :=
  if ¬o.FactorInRange then .randomFactorRefused
  else if ¬o.MinPositive then .minBackoffRefused
  else if ¬o.MaxNotBelowMin then .maxBackoffRefused
  else .accepted o.backoffReset

/-- A default that never resets the restart count. -/
def mutantManualDefault (o : Options) : Reset := o.reset.getD .manual

/-- A check of the factor that leaves out `1.0`, whose bits are `0x3FF0000000000000`. -/
def mutantExclusiveOne (bits : Nat) : Bool := bits < 0x3FF0000000000000

/-- A check of the factor that forgets that `-0.0` equals `0.0`. -/
def mutantRefusesNegativeZero (bits : Nat) : Bool := bits ≤ 0x3FF0000000000000

end BackoffOptions.Spec
