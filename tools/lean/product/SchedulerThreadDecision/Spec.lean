/-
Which schedulers of an actor system have a thread (#3601).

The scheduler of Pekko v2.0.0 always makes a thread of its own and starts it
(`actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:267, 373`). The
system passes the factory of the thread
(`actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1177-1185`), and the dedicated
scheduler of an extension gets one in the same way
(`cluster/src/main/scala/org/apache/pekko/cluster/Cluster.scala:176-187`). Only the scheduler of the
test kit has none: there the caller moves the time
(`testkit/src/main/scala/org/apache/pekko/testkit/ExplicitlyTriggeredScheduler.scala:69-81`).

A thread sleeps from one tick to the next (`LightArrayRevolverScheduler.scala:331-338`). The JVM can
always do so. The recorded difference `docs/pekko-differences/1513-no-wait-signal-scheduler.yaml`
names what a platform of ours needs for it.

The definitions speak of clocks and of what can wake a thread, not of the outcomes of `decide`.
-/

namespace SchedulerThreadDecision.Spec

/-- The clocks that a scheduler can go by. -/
inductive Clock where
  | ofPlatform
  | ofApplication

/-- What can wake a thread that sleeps until the next tick. -/
inductive Sleep where
  /-- The signals of the application, which come with a wait of their own. -/
  | onSignals
  /-- The wait of the host. -/
  | onHost

/-- `clock` is the one that the scheduler reads. One of the application replaces the one of the
platform, as an override of `clock()` does (`LightArrayRevolverScheduler.scala:103`). -/
inductive Reads (hasCustomClock platformHasClock : Bool) : Clock → Prop where
  | custom : hasCustomClock = true → Reads hasCustomClock platformHasClock .ofApplication
  | platform : hasCustomClock = false → platformHasClock = true →
      Reads hasCustomClock platformHasClock .ofPlatform

/-- A thread that sleeps this way wakes when `clock` shows the next tick. The host measures its waits
by the clock of the platform, so they say nothing about another clock. -/
inductive WakesFor (hasSignals : Bool) (reads : Clock → Prop) : Sleep → Prop where
  | signals : hasSignals = true → WakesFor hasSignals reads .onSignals
  | host : reads .ofPlatform → WakesFor hasSignals reads .onHost

/-- A thread of the scheduler can run: the platform starts it, and something wakes it. -/
def ThreadCanRun (platformHasThreads hasSignals hasCustomClock platformHasClock : Bool) : Prop :=
  platformHasThreads = true ∧
    ∃ sleep, WakesFor hasSignals (Reads hasCustomClock platformHasClock) sleep

end SchedulerThreadDecision.Spec
