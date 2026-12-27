/-
When a system on a Tokio runtime may run its default dispatcher on the workers of that runtime
(#2298).

There is no `.qnt` counterpart: no specification models how `spawn_system` picks the executor of the
default dispatcher. Pekko v2.0.0 has none either, since its pool never shares its threads with the
application (`actor/src/main/resources/reference.conf:388-400,478-486`). The difference is recorded
in `docs/pekko-differences/2298-tokio-single-worker-spawn-system.yaml`, and the condition below is
its reason: an actor that blocks must not take the last worker away from the application.
-/

namespace DefaultDispatcherChoice.Spec

/-- The runtime has a worker, and whichever of them an actor blocks, another one is left. -/
def BlockedWorkerLeavesAnother (workers : Nat) : Prop :=
  0 < workers ∧ ∀ blocked : Fin workers, ∃ other : Fin workers, other ≠ blocked

end DefaultDispatcherChoice.Spec
