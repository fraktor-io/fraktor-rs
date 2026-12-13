import HeavyQueueGuard
/-
Specification of `UtcTimeOfDay::from_epoch_millis`
(`crates/fraktor-actor-kernel-domain/src/event/utc_time_of_day.rs`, Issue #1219),
matching `org.apache.pekko.util.Helpers.currentTimeMillisToUTCString`
(`actor/src/main/scala/org/apache/pekko/util/Helpers.scala:82-88`).
-/

namespace UtcTimeOfDay.Spec

/-- Signed UTC time-of-day parts extracted from epoch milliseconds. -/
structure Parts where
  hours : Int
  minutes : Int
  seconds : Int
  millis : Int
  deriving DecidableEq, Repr

/-- Pure mathematical specification matching `Helpers.currentTimeMillisToUTCString`. -/
def fromEpochMillis (timestamp : Int) : Parts :=
  let tod := Int.tmod timestamp 86400000
  { hours := Int.tdiv tod 3600000
    minutes := Int.tmod (Int.tdiv tod 60000) 60
    seconds := Int.tmod (Int.tdiv tod 1000) 60
    millis := Int.tmod tod 1000 }

end UtcTimeOfDay.Spec
