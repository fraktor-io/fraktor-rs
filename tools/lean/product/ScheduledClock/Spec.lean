/-! The time of a clock that a scheduler updates, translated from
`crates/actor/kernel/specs/boundary/scheduled_clock_boundary.qnt`:

| `scheduled_clock_boundary.qnt` | here |
|---|---|
| `timeAfterUpdate` | `timeAfterUpdate` |
| `isReached` | `IsReached` |
| `MAX_INCREMENT`, which is `maxIncrement` of `Clock.scala:85` | `maxIncrement` |
| `mutantTimeGoesBack` | `mutantTakesTheRealTime` |
| the numbers of the model in place of the difference | `mutantComparesTheNumbers` |

and which clock a system has, translated from
`crates/actor/kernel/specs/interface/clock_extension_contract.qnt`:

| `clock_extension_contract.qnt` | here |
|---|---|
| `extensionFor` | `choice` |
| `MILLI` | `nanosPerMilli` |
| `mutantShortIntervalIsScheduled` | `mutantShortIntervalIsScheduled` |
| `mutantMillisecondIsTooShort` | `mutantMillisecondIsTooShort` |

The first model counts from the start of a walk and its times do not end. A time here is a `Long`, which turns
from the greatest number to the least (`Clock.scala:73, 96`). So two times are compared by `ahead`. -/

namespace ScheduledClock.Spec

/-- How far the time `later` is ahead of `earlier`. It is negative when `later` is behind. -/
def ahead (later earlier : Int) : Int := Int.bmod (later - earlier) (2 ^ 64)

/-- The time that comes after a time. -/
def next (time : Int) : Int := Int.bmod (time + 1) (2 ^ 64)

/-- An update takes the real time unless that is behind (`Clock.scala:95-97`). -/
def timeAfterUpdate (current now : Int) : Int := if 0 ≤ ahead now current then now else current

/-- The time stays when it is this far ahead of the last update (`Clock.scala:113`). -/
def IsReached (limit time updatedTime : Int) : Prop := limit ≤ ahead time updatedTime

/-- 100 microseconds less than the interval, and never negative (`Clock.scala:85`). -/
def maxIncrement (interval : Int) : Int := max (interval - 100000) 0

/-- An update that takes the real time even when that is behind. -/
def mutantTakesTheRealTime (_current now : Int) : Int := now

/-- An update that compares two times as numbers. -/
def mutantComparesTheNumbers (current now : Int) : Int := max current now

/-- The nanoseconds of a millisecond, the unit in which the setting is read (`Clock.scala:45`). -/
def nanosPerMilli : Nat := 1000000

/-- The clock of a system. -/
inductive Choice where
  /-- `NanoClock`. -/
  | nano
  /-- `ScheduledClock`, which is updated once in `millis` milliseconds. -/
  | scheduled (millis : Nat)

/-- A setting of at least one whole millisecond gives the scheduled clock (`Clock.scala:46-48`). -/
def choice (interval : Nat) : Choice :=
  if 0 < interval / nanosPerMilli then .scheduled (interval / nanosPerMilli) else .nano

/-- A choice that does not read the setting in whole milliseconds. -/
def mutantShortIntervalIsScheduled (interval : Nat) : Choice :=
  if 0 < interval then .scheduled (interval / nanosPerMilli) else .nano

/-- A choice that asks for more than one millisecond. -/
def mutantMillisecondIsTooShort (interval : Nat) : Choice :=
  if 1 < interval / nanosPerMilli then .scheduled (interval / nanosPerMilli) else .nano

end ScheduledClock.Spec
