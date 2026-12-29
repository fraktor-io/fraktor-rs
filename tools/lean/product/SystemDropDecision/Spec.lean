/-
When the caller that drops an actor system may wait for its end, and who goes on without the caller
(#3601).

`close` of Pekko v2.0.0 waits for the end that the threads of the dispatchers bring about
(`actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1137-1141`,
`actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146`). Such a wait ends only if those
threads need nothing from the thread that waits. The recorded difference
`docs/pekko-differences/2778-drop-of-a-system.yaml` is that dropping a system ends it, and that the
caller waits only where the host confirms that its thread may. The threads of the JVM always may.

The definitions speak of the threads and of the caller, not of the outcomes of `decide`.
-/

namespace SystemDropDecision.Spec

/-- The threads of the dispatchers run everything: no driver of the host is attached, every
dispatcher has an executor, and it runs mailboxes on other threads than the caller's. -/
def PoolRuns (driverAttached fullyPooled runsOffThread : Bool) : Prop :=
  driverAttached = false ∧ fullyPooled = true ∧ runsOffThread = true

/-- A wait of this caller holds nobody up: the host knows that the thread may wait, and the boundary
does not forbid it. `none` is a host that cannot tell. -/
def MayWait (hostAnswer : Option Bool) (boundaryPermits : Bool) : Prop :=
  hostAnswer = some true ∧ boundaryPermits = true

/-- An actor may run on this caller: the thread is not known to run the tasks of a runtime, whose
other tasks the actor could wait for, and no work of the system is under way on it. -/
def MayRunActors (hostAnswer : Option Bool) (insideOwnWork : Bool) : Prop :=
  hostAnswer ≠ some false ∧ insideOwnWork = false

/-- Waiting harms nobody and ends: the caller may block, and none of the system's work is waiting
for the caller to return. -/
def WaitEnds (callerMayBlock insideOwnWork : Bool) : Prop :=
  callerMayBlock = true ∧ insideOwnWork = false

end SystemDropDecision.Spec
