/-
Proofs about `StateEffectorMachine` (`crates/persistence-typed/domain/src/state_effector/`, #948) against
the Spec translated from
`crates/persistence-typed/kernel/specs/interface/state_sourced_effector_contract.qnt`:

| `.qnt` | theorem |
|---|---|
| `load`, `failLoad`, `timeOut` | `recovery_permit_returned_on_recovery_exit` |
| `persist`, `delete` | `persist_and_delete_propose_strictly_next_revision` |
| `commit` | `only_a_confirmed_write_commits_the_proposal` |
| `conflict`, `failWrite` | `cas_conflict_and_write_failure_always_fail_actor` |
| `poison` | `poison_pill_defers_while_busy`, `a_deferred_stop_follows_the_last_command` |
| `admit` | `commands_stashed_only_under_capacity` |
| `admitQuestion` | `questions_wait_until_the_store_answers`, `a_poison_pill_spares_questions_after_the_permit` |

Every theorem holds for all machines, also those that no actor reaches, for all 64-bit revisions and
for all sizes of the stash.
-/
import StateSourcedEffector.Funs
import StateSourcedEffector.Spec

namespace StateSourcedEffector.Proofs

open Aeneas Aeneas.Std Result fraktor_persistence_typed_domain StateSourcedEffector.Spec
open state_effector.state_effector_event state_effector.state_effector_phase
open state_effector.state_effector_machine state_effector.state_effector_step

/-- What a phase means for a command. -/
def waitOf : StateEffectorPhase → Wait
  | .Running => .handling
  | .Stopped => .stopped
  | .RequestingPermit | .Recovering | .Persisting => .busy

/-- Whether the actor still waits for its recovery permit. -/
def withoutPermit : StateEffectorPhase → Bool
  | .RequestingPermit => true
  | .Recovering | .Running | .Persisting | .Stopped => false

/-- The verdict of the Spec that a verdict of the machine stands for. -/
def verdictOf : state_effector.state_command_admit.StateCommandAdmit → Verdict
  | .HandleNow => .handle
  | .Stash => .stash
  | .Overflow => .overflow
  | .Unhandled => .refuse
  | .Stopped => .gone

/- Informal: each of the three ways out of the recovery (`Recovering.scala:124-205`), and the end of
the actor, gives the permit back when the actor holds one, keeps none, and ends the timer. -/
theorem recovery_permit_returned_on_recovery_exit (m : StateEffectorMachine)
    (event : StateEffectorEvent) (hphase : m.phase = .Recovering)
    (hevent : event = .GetFailed ∨ event = .RecoveryTimedOut ∨ event = .Ended ∨
      ∃ revision, event = .GetSucceeded revision) :
    StateEffectorMachine.step m event ⦃ next s =>
      next.phase ≠ .Recovering ∧ next.holding_permit = false ∧
      s.return_permit = m.holding_permit ∧ s.cancel_timer = true ∧
      (s.emit_recovery_failed = true ↔ event = .GetFailed ∨ event = .RecoveryTimedOut) ∧
      (s.fail_actor = true ↔ event = .GetFailed ∨ event = .RecoveryTimedOut) ⦄ := by
  rcases hevent with h | h | h | ⟨revision, h⟩ <;> subst h <;>
    simp [StateEffectorMachine.step, StateEffectorMachine.recovery_failed,
      StateEffectorMachine.recovered, StateEffectorMachine.ended, hphase, StateEffectorStep.ACCEPTED,
      StateEffectorStep.IGNORED]

/- Informal: the recovery takes the revision of the store as it is (`Recovering.scala:171,193-196`). -/
theorem a_recovery_starts_at_the_stored_revision (m : StateEffectorMachine)
    (revision : state_revision.StateRevision) (hphase : m.phase = .Recovering) :
    StateEffectorMachine.step m (.GetSucceeded revision) ⦃ next s =>
      next.phase = .Running ∧ next.committed = revision ∧ next.current = revision ∧
      next.poisoned = m.poisoned ∧ s.emit_recovery_completed = true ⦄ := by
  simp [StateEffectorMachine.step, StateEffectorMachine.recovered, hphase, StateEffectorStep.ACCEPTED,
    StateEffectorStep.IGNORED]

/- Informal: a permit starts the recovery of an actor that waits for one, and goes back from any
other. -/
theorem a_permit_is_held_or_goes_back (m : StateEffectorMachine) :
    StateEffectorMachine.step m .PermitGranted ⦃ next s =>
      (m.phase = .RequestingPermit → next.phase = .Recovering ∧ next.holding_permit = true ∧
        s.return_permit = false) ∧
      (m.phase ≠ .RequestingPermit → next = m ∧ s.return_permit = true) ⦄ := by
  obtain ⟨phase, committed, current, holding, poisoned⟩ := m
  cases phase <;>
    simp [StateEffectorMachine.step, StateEffectorMachine.permit_granted, StateEffectorStep.ACCEPTED,
      StateEffectorStep.IGNORED]

/- Informal: the revision after another one is one higher, and the last 64-bit one has none. -/
theorem next_revision_is_the_proposal (revision : state_revision.StateRevision) :
    ∃ next, state_revision.StateRevision.next revision = ok next ∧
      next.map (·.raw.val) = proposal revision.raw.val := by
  have hnext := U64.checked_add_bv_spec revision.raw 1#u64
  cases hadd : U64.checked_add revision.raw 1#u64 with
  | none =>
    refine ⟨none, by simp [state_revision.StateRevision.next, hadd, lift], ?_⟩
    rw [hadd] at hnext
    have hlast : ¬ revision.raw.val + 1 < 2 ^ 64 := by scalar_tac
    simp only [proposal, hlast, ↓reduceIte, Option.map_none]
  | some raw =>
    refine ⟨some ⟨raw⟩, by simp [state_revision.StateRevision.next, hadd, lift], ?_⟩
    rw [hadd] at hnext
    have hfits : revision.raw.val + 1 < 2 ^ 64 := by scalar_tac
    have hvalue : raw.val = revision.raw.val + 1 := by scalar_tac
    simp only [proposal, hfits, ↓reduceIte, Option.map_some, hvalue]

/- Informal: a write names the revision after the confirmed one (`Running.scala:208,222`,
`DurableStateStoreInteractions.scala:58,74`). It begins only while the actor handles commands, and
the last 64-bit revision has none after it. The confirmed revision stays. -/
theorem persist_and_delete_propose_strictly_next_revision (m : StateEffectorMachine)
    (event : StateEffectorEvent) (hevent : event = .BeginPersist ∨ event = .BeginDelete) :
    StateEffectorMachine.step m event ⦃ next s =>
      s.proposed_revision.map (·.raw.val) =
        (if waitOf m.phase = .handling then proposal m.committed.raw.val else none) ∧
      next.committed = m.committed ∧
      (s.accepted = true ↔ s.proposed_revision.isSome) ∧
      (s.accepted = true → next.phase = .Persisting ∧ some next.current = s.proposed_revision) ∧
      (s.accepted = false → next = m) ⦄ := by
  obtain ⟨phase, committed, current, holding, poisoned⟩ := m
  obtain ⟨proposed, hnext, hproposed⟩ := next_revision_is_the_proposal committed
  rcases hevent with h | h <;> subst h <;> cases phase <;> cases proposed <;>
    simp_all [StateEffectorMachine.step, StateEffectorMachine.begin_write, StateEffectorStep.ACCEPTED,
      StateEffectorStep.IGNORED, waitOf]

/- Informal: only the success of the open write moves the confirmed revision, to the proposed one
(`Running.scala:319-329,341-349`). -/
theorem only_a_confirmed_write_commits_the_proposal (m : StateEffectorMachine) :
    StateEffectorMachine.step m .WriteSucceeded ⦃ next s =>
      (m.phase = .Persisting → next.phase = .Running ∧ next.committed = m.current ∧
        s.fail_actor = false) ∧
      (m.phase ≠ .Persisting → next = m ∧ s.accepted = false) ⦄ := by
  obtain ⟨phase, committed, current, holding, poisoned⟩ := m
  cases phase <;>
    simp [StateEffectorMachine.step, StateEffectorMachine.written, StateEffectorStep.ACCEPTED,
      StateEffectorStep.IGNORED]

/- Informal: a conflict of revisions is a failed write as any other (`Running.scala:331-354`). -/
theorem cas_conflict_and_write_failure_always_fail_actor (m : StateEffectorMachine)
    (event : StateEffectorEvent) (hevent : event = .WriteFailed ∨ event = .RevisionConflict) :
    StateEffectorMachine.step m event ⦃ next s =>
      next.committed = m.committed ∧ next.current = m.current ∧
      (s.fail_actor = true ↔ m.phase = .Persisting) ∧
      (m.phase = .Persisting → next.phase = .Stopped) ∧
      (m.phase ≠ .Persisting → next = m) ⦄ := by
  obtain ⟨phase, committed, current, holding, poisoned⟩ := m
  rcases hevent with h | h <;> subst h <;> cases phase <;>
    simp [StateEffectorMachine.step, StateEffectorMachine.write_failed, StateEffectorStep.ACCEPTED,
      StateEffectorStep.IGNORED]

/- Informal: a pill stops an actor at once only when nothing is open
(`RequestingRecoveryPermit.scala:69-71`, `Recovering.scala:104-108`, `Running.scala:125-128,357-363`).
Until then the actor takes no more commands. -/
theorem poison_pill_defers_while_busy (m : StateEffectorMachine) (idle : Bool)
    (stashed capacity : U64) :
    StateEffectorMachine.step m (.PoisonPill idle) ⦃ next s =>
      next.poisoned = true ∧
      (waitOf m.phase = .busy → s.stop_actor = false ∧ next.phase = m.phase ∧
        StateEffectorMachine.admit_command next stashed capacity = ok .Unhandled) ∧
      (m.phase = .Running → (s.stop_actor = true ↔ idle = true)) ⦄ := by
  obtain ⟨phase, committed, current, holding, poisoned⟩ := m
  cases phase <;> cases idle <;>
    simp [StateEffectorMachine.step, StateEffectorMachine.poison_pill, StateEffectorStep.ACCEPTED,
      StateEffectorStep.IGNORED, StateEffectorMachine.admit_command, waitOf]

/- Informal: once no command waits, an actor that handles commands stops exactly when it got a pill
before (`Recovering.scala:190-191`, `Running.scala:379-382`). -/
theorem a_deferred_stop_follows_the_last_command (m : StateEffectorMachine) :
    StateEffectorMachine.step m .StashDrained ⦃ next s =>
      (s.stop_actor = true ↔ m.phase = .Running ∧ m.poisoned = true) ∧
      (s.stop_actor = true → next.phase = .Stopped) ∧
      (s.stop_actor = false → next = m) ⦄ := by
  obtain ⟨phase, committed, current, holding, poisoned⟩ := m
  cases phase <;> cases poisoned <;>
    simp [StateEffectorMachine.step, StateEffectorMachine.stash_drained, StateEffectorStep.ACCEPTED,
      StateEffectorStep.IGNORED]

/- Informal: the machine and `admit` of the contract agree in every phase, for every size. -/
theorem commands_stashed_only_under_capacity (m : StateEffectorMachine) (stashed capacity : U64) :
    StateEffectorMachine.admit_command m stashed capacity ⦃ v =>
      verdictOf v = verdict (waitOf m.phase) (m.poisoned = true) stashed.val capacity.val ⦄ := by
  obtain ⟨phase, committed, current, holding, poisoned⟩ := m
  cases phase <;> cases poisoned <;> by_cases hroom : stashed.val < capacity.val <;>
    simp [StateEffectorMachine.admit_command, waitOf, verdictOf, verdict, hroom]

/- Informal: the machine and `admitQuestion` of the contract agree in every phase, for every size
(`RequestingRecoveryPermit.scala:59-66`, `Recovering.scala:101-103`, `Running.scala:116-118,299-301`). -/
theorem questions_wait_until_the_store_answers (m : StateEffectorMachine) (stashed capacity : U64) :
    StateEffectorMachine.admit_question m stashed capacity ⦃ v =>
      verdictOf v = questionVerdict (waitOf m.phase) (withoutPermit m.phase = true)
        (m.poisoned = true) stashed.val capacity.val ⦄ := by
  obtain ⟨phase, committed, current, holding, poisoned⟩ := m
  cases phase <;> cases poisoned <;> by_cases hroom : stashed.val < capacity.val <;>
    simp [StateEffectorMachine.admit_question, StateEffectorMachine.admit_command, waitOf, withoutPermit,
      verdictOf, questionVerdict, hroom]

/- Informal: once the actor has its permit, a poison pill changes nothing for a question as long as the
actor stays in its phase (`Recovering.scala:101-103,113-115`, `Running.scala:299-301,357-361`). -/
theorem a_poison_pill_spares_questions_after_the_permit (m : StateEffectorMachine) (idle : Bool)
    (stashed capacity : U64) (hphase : m.phase ≠ .RequestingPermit) :
    StateEffectorMachine.step m (.PoisonPill idle) ⦃ next _ =>
      next.phase = m.phase →
        StateEffectorMachine.admit_question next stashed capacity =
          StateEffectorMachine.admit_question m stashed capacity ⦄ := by
  obtain ⟨phase, committed, current, holding, poisoned⟩ := m
  cases phase <;> cases idle <;>
    simp_all [StateEffectorMachine.step, StateEffectorMachine.poison_pill, StateEffectorStep.ACCEPTED,
      StateEffectorStep.IGNORED, StateEffectorMachine.admit_question, StateEffectorMachine.admit_command]

end StateSourcedEffector.Proofs
