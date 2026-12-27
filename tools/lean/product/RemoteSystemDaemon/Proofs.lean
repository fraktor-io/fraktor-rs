/-
Proofs about the decisions of the remote daemon (`crates/remote/kernel-domain/src/remote_daemon/`,
#453) against the Spec translated from
`crates/remote/kernel/specs/interface/remote_system_daemon_contract.qnt`.
Every theorem covers all inputs.

| `remote_system_daemon_contract.qnt` | theorem |
|---|---|
| `verdict` | `verdict_refines`, `creates_iff_nothing_refuses` |
| `untrustedDeploysNothing`, `deploysListedClassesOnly` | `creates_iff_nothing_refuses` |
| `terminatingStopsEveryChild`, `creationExcludesTheHook` | `terminating_creates_nothing` |
| `hookDoneWithoutChildren` | `hook_done_iff` |
| `watchesSupervisorsOfItsChildren` | `watched_iff_children`, `watch_changes_when_needed` |
| `selected` | `same_child_iff_path_names_it` |
-/
import RemoteSystemDaemon.Funs
import RemoteSystemDaemon.Spec

namespace RemoteSystemDaemon.Proofs

open Aeneas Aeneas.Std Result fraktor_remote_kernel_domain.remote_daemon

abbrev Request := create_request.CreateRequest
abbrev Verdict := create_verdict.CreateVerdict
abbrev Watch := supervisor_watch.SupervisorWatch

/-- Abstraction from the extracted verdict to `Spec.Outcome`. -/
def absVerdict : Verdict → Spec.Outcome
  | .Untrusted => .refusedUntrusted
  | .ClassNotAllowed => .refusedClass
  | .OtherPath => .refusedPath
  | .Terminating => .refusedTerminating
  | .Create => .created

/- Informal: the verdict is the first check that refuses. -/
theorem verdict_refines (request : Request) (terminating : Bool) :
    ∃ verdict, create_verdict.CreateVerdict.of request terminating = ok verdict ∧
      absVerdict verdict = Spec.verdict request.is_untrusted request.is_class_allowed
        request.is_remote_path terminating := by
  obtain ⟨untrusted, allowed, remote⟩ := request
  cases untrusted <;> cases allowed <;> cases remote <;> cases terminating <;>
    simp [create_verdict.CreateVerdict.of, absVerdict, Spec.verdict, Spec.checks]

/- Informal: a child needs a trusting node, a listed class, a path below `/remote` and a daemon that
does not terminate. -/
theorem creates_iff_nothing_refuses (untrusted allowed remote terminating : Bool) :
    Spec.verdict untrusted allowed remote terminating = .created ↔
      untrusted = false ∧ allowed = true ∧ remote = true ∧ terminating = false := by
  cases untrusted <;> cases allowed <;> cases remote <;> cases terminating <;> decide

/- Informal: nothing is created once the hook has the switch, whatever is asked for. -/
theorem terminating_creates_nothing (request : Request) :
    create_verdict.CreateVerdict.of request true ≠ ok .Create := by
  obtain ⟨verdict, hVerdict, hSpec⟩ := verdict_refines request true
  intro created
  rw [hVerdict] at created
  obtain rfl : verdict = .Create := by simpa using created
  simpa using ((creates_iff_nothing_refuses _ _ _ _).mp hSpec.symm).2.2.2

/- Informal: the hook is done when it has arrived and no child is left, and not earlier. -/
theorem hook_done_iff (terminating hasChildren : Bool) :
    ∃ progress, hook_progress.HookProgress.of terminating hasChildren = ok progress ∧
      (progress = .Done ↔ Spec.HookDone terminating hasChildren) := by
  cases terminating <;> cases hasChildren <;>
    simp [hook_progress.HookProgress.of, Spec.HookDone]

/- Informal: the uid 0 names every incarnation, and any other uid only its own. -/
theorem same_child_iff_path_names_it (requested child : I32) :
    ∃ found, child_match.ChildMatch.of requested child = ok found ∧
      (found = .Same ↔ Spec.Names requested.val child.val) := by
  by_cases hzero : requested = 0#i32
  · subst hzero
    exact ⟨.Same, by simp [child_match.ChildMatch.of, child_match.ChildMatch.UNDEFINED_UID],
      by simp [Spec.Names]⟩
  · have hz : requested.val ≠ 0 := fun h => hzero (by scalar_tac)
    by_cases hsame : requested = child
    · subst hsame
      exact ⟨.Same, by simp [child_match.ChildMatch.of], by simp [Spec.Names]⟩
    · have hs : requested.val ≠ child.val := fun h => hsame (by scalar_tac)
      exact ⟨.OtherIncarnation,
        by simp [child_match.ChildMatch.of, child_match.ChildMatch.UNDEFINED_UID, hzero, hsame],
        by simp [Spec.Names, hz, hs]⟩

/-- What the daemon decides about its watch at a change of an entry with `children` children. An
entry without a child does not exist (`RemoteDaemon.scala:110-113`). -/
def decide (children : Nat) : Spec.Change → Result Watch
  | .added => supervisor_watch.SupervisorWatch.on_added (0 < children)
  | .removed => supervisor_watch.SupervisorWatch.on_removed (0 < children) (0 < children - 1)

/-- Whether the supervisor is watched after a decision. -/
def applied (watched : Bool) : Watch → Bool
  | .Watch => true
  | .Unwatch => false
  | .Keep => watched

/-- The number of children, and whether their supervisor is watched, after `changes`. -/
def run (children : Nat) (watched : Bool) : List Spec.Change → Result (Nat × Bool)
  | [] => ok (children, watched)
  | change :: rest => do
    let decision ← decide children change
    run (Spec.count children change) (applied watched decision) rest

/- Informal: one change keeps the supervisor watched exactly as long as it has a child here. A watch
starts only without one, and ends only with one, so none is started or ended twice. -/
theorem watch_changes_when_needed (children : Nat) (change : Spec.Change) :
    ∃ decision, decide children change = ok decision ∧
      applied (0 < children) decision = (0 < Spec.count children change : Bool) ∧
      (decision = .Watch ↔ children = 0 ∧ change = .added) ∧
      (decision = .Unwatch ↔ children = 1 ∧ change = .removed) := by
  match children, change with
  | 0, .added => exact ⟨.Watch, by simp [decide, supervisor_watch.SupervisorWatch.on_added,
      applied, Spec.count]⟩
  | 0, .removed => exact ⟨.Keep, by simp [decide, supervisor_watch.SupervisorWatch.on_removed,
      applied, Spec.count]⟩
  | 1, .removed => exact ⟨.Unwatch, by simp [decide, supervisor_watch.SupervisorWatch.on_removed,
      applied, Spec.count]⟩
  | n + 1, .added => exact ⟨.Keep, by simp [decide, supervisor_watch.SupervisorWatch.on_added,
      applied, Spec.count]⟩
  | n + 2, .removed => exact ⟨.Keep, by simp [decide, supervisor_watch.SupervisorWatch.on_removed,
      applied, Spec.count]⟩

/- Informal: by induction on the changes, from an entry that already agrees with its watch. -/
theorem watched_iff_children (changes : List Spec.Change) (children : Nat) :
    ∃ left, run children (0 < children) changes = ok (left, (0 < left : Bool)) := by
  induction changes generalizing children with
  | nil => exact ⟨children, rfl⟩
  | cons change rest ih =>
    obtain ⟨decision, hDecide, hApplied, _⟩ := watch_changes_when_needed children change
    obtain ⟨left, hLeft⟩ := ih (Spec.count children change)
    exact ⟨left, by simpa [run, hDecide, hApplied] using hLeft⟩

end RemoteSystemDaemon.Proofs
