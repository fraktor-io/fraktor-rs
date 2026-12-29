/-
When a system on a Tokio runtime may run its default dispatcher on the workers of that runtime
(#2298, #3601).

There is no `.qnt` counterpart: no specification models how the host of a system picks the executor of
the default dispatcher. In Pekko v2.0.0 a system runs it on the `ExecutionContext` that it is given, or
else on a pool of its own (`actor/src/main/resources/reference.conf:388-400,476-486`,
`actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:597-624`). The workers of the
runtime play the part of the former only under the condition below: an actor that blocks must not take
the last worker away from the application. Threads that have entered the runtime play the part of the
pool otherwise.
-/

namespace DefaultDispatcherChoice.Spec

/-- The runtime has a worker, and whichever of them an actor blocks, another one is left. -/
def BlockedWorkerLeavesAnother (workers : Nat) : Prop :=
  0 < workers ∧ ∀ blocked : Fin workers, ∃ other : Fin workers, other ≠ blocked

end DefaultDispatcherChoice.Spec
