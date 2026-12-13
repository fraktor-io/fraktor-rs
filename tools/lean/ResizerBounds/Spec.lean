import HeavyQueueGuard
/-
The pure bound and schedule judgments of a resizable pool, translated from the Quint model
`crates/fraktor-actor/specs/resizable_pool.qnt` (#1357, #1771), which is checked by Quint Verify
and replayed against the Rust code by `crates/fraktor-actor/tests/resizable_pool_mbt_test.rs`.
The model names Pekko v2.0.0 `routing/Resizer.scala` and `ResizerSpec.scala:144-158`.

What is translated:

| `resizable_pool.qnt`           | here                  |
|--------------------------------|-----------------------|
| `isTimeForResize(counter)`     | `isTimeForResize`     |
| `clamp(proposed)`              | `clamp`               |
| `startsAtLowerBound`           | `StartsAtLowerBound`  |
| `withinUpperBound`             | `WithinUpperBound`    |
| `sectionInstances = 1` (#1771) | `sectionInitialSize`  |
-/

namespace ResizerBounds.Spec

/-- `isTimeForResize(counter)`: true when `counter` is a multiple of `messagesPerResize`
(and `messagesPerResize > 0`). -/
def isTimeForResize (messagesPerResize counter : Nat) : Bool :=
  if messagesPerResize = 0 then false else decide (counter % messagesPerResize = 0)

/-- `clamp(proposed)` between `lower` and `upper`. -/
def clamp (lower upper proposed : Int) : Int :=
  if proposed < lower then lower else if proposed > upper then upper else proposed

/-- The delta that adjusts `current + delta` to `clamp lower upper (current + delta)`. -/
def clampedDelta (lower upper current delta : Int) : Int :=
  clamp lower upper (current + delta) - current

/-- `startsAtLowerBound`: the pool size after applying `delta'` is at least `lower`. -/
def StartsAtLowerBound (lower current delta' : Int) : Prop :=
  lower ≤ current + delta'

/-- `withinUpperBound`: the pool size after applying `delta'` is at most `upper`. -/
def WithinUpperBound (upper current delta' : Int) : Prop :=
  current + delta' ≤ upper

/-- `sectionInstances = 1` (#1771): a deployment section that omits `nr-of-instances` starts
with 1 routee before the initial resize raises it to `lower`. -/
def sectionInstances : Int := 1

end ResizerBounds.Spec
