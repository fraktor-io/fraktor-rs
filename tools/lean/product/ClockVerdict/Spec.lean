/-! When an actor system may start, translated from `crates/actor/kernel/specs/impl/system_clock_requirement_impl.qnt` (#3053):

| `system_clock_requirement_impl.qnt` | here |
|---|---|
| `ClockSource` | `Source` |
| `create` starts a system when `state.sources` holds a source of a clock | `MayStart` |
| `mutantCreateWithoutClock` | `mutantAlwaysAccepts` |
| `mutantCreateAsksTheBoundaryAlone` | `mutantAsksTheBoundaryAlone` |
-/

namespace ClockVerdict.Spec

/-- A source from which a system can have its clock. -/
inductive Source where
  | boundaryClock
  | clockSetup
  | schedulerSetup
  deriving DecidableEq

/-- A system may start when at least one source is there. -/
def MayStart (isThere : Source → Bool) : Prop :=
  ∃ source, isThere source = true

/-- A start that never asks for a clock. -/
def mutantAlwaysAccepts (_ : Source → Bool) : Bool := true

/-- A start that takes no clock from a setup. -/
def mutantAsksTheBoundaryAlone (isThere : Source → Bool) : Bool :=
  isThere .boundaryClock

end ClockVerdict.Spec
