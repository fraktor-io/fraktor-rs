/-
Proofs about the decisions of the remote daemon (`crates/remote/kernel-domain/src/remote_daemon/`,
#453) against the Spec translated from
`crates/remote/kernel/specs/interface/remote_system_daemon_contract.qnt`.
Every theorem covers all inputs, a full counter of creations included.

| `remote_system_daemon_contract.qnt` | theorem |
|---|---|
| `verdict` | `admit_refines`, `creates_iff_nothing_refuses` |
| `untrustedDeploysNothing`, `deploysListedClassesOnly` | `creates_iff_nothing_refuses` |
| `terminatingStopsEveryChild` | `terminating_stays`, `creates_iff_nothing_refuses` |
| `hookDoneWithoutChildren` | `hook_done_iff`, `hook_waits_for_an_open_creation` |
| `watchesSupervisorsOfItsChildren` | `watched_iff_children`, `watch_changes_when_needed` |
| `selected` | `same_child_iff_path_names_it` |
-/
import RemoteSystemDaemon.Funs
import RemoteSystemDaemon.Spec

namespace RemoteSystemDaemon.Proofs

open Aeneas Aeneas.Std Result fraktor_remote_kernel_domain.remote_daemon

abbrev Lifecycle := daemon_lifecycle.DaemonLifecycle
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

private theorem saturating_add_one (x : U32) :
    (core.num.U32.saturating_add x 1#u32).val = min (UScalar.max .U32) (x.val + 1) := by
  have hmax : UScalar.max .U32 < 2 ^ 32 := by scalar_tac
  have hlt : min (UScalar.max .U32) (x.val + 1) < 2 ^ 32 :=
    Nat.lt_of_le_of_lt (Nat.min_le_left _ _) hmax
  change (BitVec.ofNat 32 (min (UScalar.max .U32) (x.val + 1))).toNat = _
  rw [BitVec.toNat_ofNat, Nat.mod_eq_of_lt hlt]

private theorem saturating_sub_one (x : U32) :
    (core.num.U32.saturating_sub x 1#u32).val = x.val - 1 := by
  have hx : x.val < 2 ^ 32 := by scalar_tac
  have hlt : x.val - 1 < 2 ^ 32 := Nat.lt_of_le_of_lt (Nat.sub_le x.val 1) hx
  change (BitVec.ofNat 32 (max 0 (x.val - 1))).toNat = _
  rw [Nat.max_eq_right (Nat.zero_le _), BitVec.toNat_ofNat, Nat.mod_eq_of_lt hlt]

/- Informal: the verdict is the first check that refuses. Only a creation opens the count, and no
verdict touches the switch. -/
theorem admit_refines (life : Lifecycle) (request : Request) :
    ∃ next verdict,
      daemon_lifecycle.DaemonLifecycle.admit life request = ok (next, verdict) ∧
      absVerdict verdict = Spec.verdict request.is_untrusted request.is_class_allowed
        request.is_remote_path life.is_terminating ∧
      next.is_terminating = life.is_terminating ∧
      next.creations.val =
        if absVerdict verdict = .created then min (UScalar.max .U32) (life.creations.val + 1)
        else life.creations.val := by
  obtain ⟨terminating, creations⟩ := life
  obtain ⟨untrusted, allowed, remote⟩ := request
  cases untrusted <;> cases allowed <;> cases remote <;> cases terminating <;>
    simp [daemon_lifecycle.DaemonLifecycle.admit, absVerdict, Spec.verdict, Spec.checks, lift,
      saturating_add_one]

/- Informal: a child needs a trusting node, a listed class, a path below `/remote` and a daemon that
does not terminate. -/
theorem creates_iff_nothing_refuses (untrusted allowed remote terminating : Bool) :
    Spec.verdict untrusted allowed remote terminating = .created ↔
      untrusted = false ∧ allowed = true ∧ remote = true ∧ terminating = false := by
  cases untrusted <;> cases allowed <;> cases remote <;> cases terminating <;> decide

/- Informal: the end of a creation takes one from the count, which stays at zero there. -/
theorem end_creation_refines (life : Lifecycle) :
    ∃ next, daemon_lifecycle.DaemonLifecycle.end_creation life = ok next ∧
      next.is_terminating = life.is_terminating ∧ next.creations.val = life.creations.val - 1 := by
  simp [daemon_lifecycle.DaemonLifecycle.end_creation, lift, saturating_sub_one]

/- Informal: nothing turns the switch off again, and the hook leaves the count as it is. -/
theorem terminating_stays (life : Lifecycle) :
    ∃ next, daemon_lifecycle.DaemonLifecycle.terminate life = ok next ∧
      next.is_terminating = true ∧ next.creations = life.creations :=
  ⟨_, rfl, rfl, rfl⟩

/- Informal: the hook is done without children and without an open creation, and not earlier. -/
theorem hook_done_iff (life : Lifecycle) (hasChildren : Bool) :
    ∃ done, daemon_lifecycle.DaemonLifecycle.is_hook_done life hasChildren = ok done ∧
      (done = true ↔ Spec.HookDone life.is_terminating life.creations.val hasChildren) := by
  obtain ⟨terminating, creations⟩ := life
  by_cases h : creations = 0#u32
  · subst h
    cases terminating <;> cases hasChildren <;>
      simp [daemon_lifecycle.DaemonLifecycle.is_hook_done, Spec.HookDone]
  · have hval : creations.val ≠ 0 := fun hzero => h (by scalar_tac)
    cases terminating <;> cases hasChildren <;>
      simp [daemon_lifecycle.DaemonLifecycle.is_hook_done, Spec.HookDone, h, hval]

/- Informal: a hook that arrives during a creation is not done before the creation is over, whatever
the table of children says. -/
theorem hook_waits_for_an_open_creation (life next : Lifecycle) (request : Request)
    (hasChildren : Bool)
    (admitted : daemon_lifecycle.DaemonLifecycle.admit life request = ok (next, .Create)) :
    (do let hooked ← daemon_lifecycle.DaemonLifecycle.terminate next
        daemon_lifecycle.DaemonLifecycle.is_hook_done hooked hasChildren) = ok false := by
  obtain ⟨next', verdict, hAdmit, _, _, hCount⟩ := admit_refines life request
  rw [admitted] at hAdmit
  obtain ⟨rfl, rfl⟩ : next = next' ∧ create_verdict.CreateVerdict.Create = verdict := by
    simpa using hAdmit
  have hopen : next.creations ≠ 0#u32 := by
    intro hzero
    rw [hzero] at hCount
    simp [absVerdict] at hCount
    scalar_tac
  simp [daemon_lifecycle.DaemonLifecycle.terminate, daemon_lifecycle.DaemonLifecycle.is_hook_done,
    hopen]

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
