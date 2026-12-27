import BackoffFactorRange.Spec

/-! When the options of a backoff supervisor are accepted, translated from
`crates/actor/kernel/specs/interface/backoff_options_contract.qnt` (#3040):

| `backoff_options_contract.qnt` | here |
|---|---|
| `BackoffReset` | `Reset` |
| `Options`, without `builder`, on which `built` does not depend | `Options` |
| `backoffReset` | `Options.backoffReset` |
| `built`: `o.minBackoff > 0` | `Options.MinPositive` |
| `built`: `o.maxBackoff >= o.minBackoff` | `Options.MaxNotBelowMin` |
| `built`: `isInUnitInterval(o.randomFactor)` | `Options.FactorInRange` |
| `resetHolds` | `Options.ResetInRange` |
| `Outcome`, `Rule` | `Outcome` |
| the invariant `refusalNamesTheFirstBrokenRule` | `Outcome.IsOf` of the four refusals |
| the invariants `acceptedOptionsBreakNoRule` and `acceptedResetIsTheConfiguredOne` | `Outcome.IsOf` of `accepted` |
| `mutantChecksFactorFirst` | `mutantChecksFactorFirst` |
| `mutantDefaultsToManualReset` | `mutantDefaultsToManualReset` |
| `mutantIgnoresResetBounds` | `mutantIgnoresResetBounds` |

The mutants that change the range of the factor are in `BackoffFactorRange.Spec`. Durations are
counts of nanoseconds. -/

namespace BackoffOptions.Spec

open BackoffFactorRange.Spec (Double)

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

def FactorInRange (o : Options) : Prop := o.randomFactor.IsInUnitInterval

/-- Only an automatic reset has a duration to check. -/
def ResetInRange (o : Options) : Prop :=
  ∀ resetBackoff, o.backoffReset = .auto resetBackoff →
    o.minBackoff ≤ resetBackoff ∧ resetBackoff ≤ o.maxBackoff

end Options

/-- What the build of the options gives. -/
inductive Outcome where
  | accepted (reset : Reset)
  | minBackoffRefused
  | maxBackoffRefused
  | randomFactorRefused
  | resetBackoffRefused (resetBackoff : Nat)

/-- A refusal names a rule that is broken while every rule before it holds. Accepted options break no
rule and have the configured reset. -/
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
/-- The factor is checked before the durations. -/
noncomputable def mutantChecksFactorFirst (o : Options) : Outcome :=
  if ¬o.FactorInRange then .randomFactorRefused
  else if ¬o.MinPositive then .minBackoffRefused
  else if ¬o.MaxNotBelowMin then .maxBackoffRefused
  else .accepted o.backoffReset

/-- Options without a configured reset never reset the count on their own. -/
def mutantDefaultsToManualReset (o : Options) : Reset := o.reset.getD .manual

open Classical in
/-- The automatic reset has no bounds. -/
noncomputable def mutantIgnoresResetBounds (o : Options) : Outcome :=
  if ¬o.MinPositive then .minBackoffRefused
  else if ¬o.MaxNotBelowMin then .maxBackoffRefused
  else if ¬o.FactorInRange then .randomFactorRefused
  else .accepted o.backoffReset

end BackoffOptions.Spec
