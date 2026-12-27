/-
Proofs about `DefaultDispatcherDecision::decide`
(`crates/actor/kernel-domain/src/executor/default_dispatcher_decision.rs`, #2298) against
`BlockedWorkerLeavesAnother`, which speaks of the workers one by one and of no number to compare
with. `Spec.lean` says where it comes from.

Both theorems hold for every `usize`, also for a runtime with 0 workers.
-/
import DefaultDispatcherChoice.Funs
import DefaultDispatcherChoice.Spec

namespace DefaultDispatcherChoice.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain DefaultDispatcherChoice.Spec

abbrev Decision := executor.default_dispatcher_decision.DefaultDispatcherDecision

/-- `decide` ends without a panic and with `decision`. -/
def Decides (workers : Usize) (decision : Decision) : Prop :=
  executor.default_dispatcher_decision.DefaultDispatcherDecision.decide workers = ok decision

/- Informal: with one worker, that one has no other. With two or more, worker 1 is another one than
worker 0, and worker 0 is another one than the rest. -/
private theorem leaves_another_iff (workers : Nat) :
    BlockedWorkerLeavesAnother workers ↔ 1 < workers := by
  unfold BlockedWorkerLeavesAnother
  constructor
  · rintro ⟨hpos, hother⟩
    obtain ⟨⟨other, hlt⟩, hne⟩ := hother ⟨0, hpos⟩
    have hzero : other ≠ 0 := fun heq => hne (Fin.ext heq)
    scalar_tac
  · intro hmany
    refine ⟨by scalar_tac, ?_⟩
    rintro ⟨blocked, hlt⟩
    by_cases hzero : blocked = 0
    · exact ⟨⟨1, hmany⟩, fun heq => by simp [hzero] at heq⟩
    · exact ⟨⟨0, by scalar_tac⟩, fun heq => hzero (Fin.val_eq_of_eq heq).symm⟩

/- Informal: `decide` compares the number with 1, as `leaves_another_iff` does. -/
theorem runs_on_workers_exactly_when_a_blocked_worker_leaves_another (workers : Usize) :
    Decides workers .RunOnWorkers ↔ BlockedWorkerLeavesAnother workers.val := by
  rw [leaves_another_iff]
  unfold Decides executor.default_dispatcher_decision.DefaultDispatcherDecision.decide
  split
  · simp only [true_iff]
    scalar_tac
  · simp only [ok.injEq, reduceCtorEq, false_iff]
    scalar_tac

/- Informal: the other branch of the same comparison. So `decide` always ends with one of the two. -/
theorem drives_on_blocking_threads_exactly_when_a_blocked_worker_leaves_none (workers : Usize) :
    Decides workers .DriveOnBlockingThreads ↔ ¬ BlockedWorkerLeavesAnother workers.val := by
  rw [leaves_another_iff]
  unfold Decides executor.default_dispatcher_decision.DefaultDispatcherDecision.decide
  split
  · simp only [ok.injEq, reduceCtorEq, false_iff]
    scalar_tac
  · simp only [true_iff]
    scalar_tac

end DefaultDispatcherChoice.Proofs
