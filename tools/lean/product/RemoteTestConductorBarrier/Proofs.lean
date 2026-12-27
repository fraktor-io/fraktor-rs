import RemoteTestConductorBarrier.Funs

/-! The rules of the barrier coordinator and of the startup of the controller, from Apache Pekko
v2.0.0 `multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala`.

The coordinator keeps the clients, and the decisions get their numbers. Where a rule of Pekko is
about sets, the theorem is about finite sets of any size with these numbers. -/

open Aeneas.Std
open fraktor_remote_testkit.testconductor.barrier_domain
open barrier_machine barrier_input barrier_effect barrier_phase coordination_fault
open startup_gate startup_outcome

namespace RemoteTestConductorBarrier.Proofs

attribute [local simp] BarrierMachine.step BarrierMachine.stay BarrierMachine.raise
  BarrierMachine.handle_barrier BarrierMachine.remove_client BarrierMachine.join
  BarrierMachine.open BarrierMachine.client_disconnected BarrierMachine.register_node
  BarrierMachine.new BarrierMachine.after_restart StartupGate.new StartupGate.register lift

/-- Looks at each branch of a decision on its own. -/
local macro "each_branch" : tactic =>
  `(tactic| ((repeat' split) <;> first | (grind; done) | (simp_all; done) | scalar_tac))

/-- `registered` and `arrived` count the clients and those of them that have arrived. -/
structure Counts {Client : Type} [DecidableEq Client] (clients here : Finset Client)
    (registered arrived : U64) : Prop where
  subset : here ⊆ clients
  registered : registered.val = clients.card
  arrived : arrived.val = here.card

section Sets

variable {Client : Type} [DecidableEq Client] {clients here : Finset Client} {registered arrived : U64}

/-- Nobody has arrived exactly when the number is 0. -/
theorem nobody_arrived_iff (counts : Counts clients here registered arrived) :
    arrived = 0#u64 ↔ here = ∅ := by
  rw [UScalar.eq_equiv, counts.arrived]
  simp

/-- Nobody is missing exactly when both numbers are the same. -/
theorem nobody_missing_iff (counts : Counts clients here registered arrived) :
    registered = arrived ↔ clients \ here = ∅ := by
  rw [UScalar.eq_equiv, counts.registered, counts.arrived, Finset.sdiff_eq_empty_iff_subset]
  constructor
  · intro same
    exact (Finset.eq_of_subset_of_card_le counts.subset (Nat.le_of_eq same)).symm.subset
  · intro all
    rw [Finset.Subset.antisymm all counts.subset]

end Sets

-- Conductor.scala:605-612. A restart forgets everything, and only the restart sets the latch.
theorem restart_forgets_all_and_sets_the_latch :
    ∃ fresh restarted, BarrierMachine.new = .ok fresh ∧ BarrierMachine.after_restart = .ok restarted ∧
      fresh.failed = false ∧ restarted = { fresh with failed := true } ∧ fresh.phase = .Idle := by
  simp

-- Conductor.scala:605-608. No message sets or clears the latch.
theorem latch_never_changes (s : BarrierMachine) (input : BarrierInput) :
    ∃ t, s.step input = .ok t ∧ t.next.failed = s.failed := by
  cases input <;> cases h : s.phase <;> simp [h] <;> each_branch

-- Conductor.scala:631-632.
theorem failed_latch_rejects_all_barriers (s : BarrierMachine) (barrier : U32) (known : Bool)
    (registered arrived deadline : U64) (idle : s.phase = .Idle) (failed : s.failed = true) :
    s.step (.EnterBarrier barrier known registered arrived deadline) =
      .ok { next := s, effect := .ReplyBarrierResult false } := by
  simp [idle, failed]

-- Conductor.scala:633-639. An idle coordinator that has not failed lets the only connection pass,
-- turns a stranger away, and opens the barrier for anybody else. `here` are the clients of the
-- connection that enters.
theorem idle_entry {Client : Type} [DecidableEq Client] {clients here : Finset Client}
    (s : BarrierMachine) (barrier : U32) (known : Bool) (registered arrived deadline : U64)
    (idle : s.phase = .Idle) (holds : s.failed = false) (counts : Counts clients here registered arrived) :
    ∃ t, s.step (.EnterBarrier barrier known registered arrived deadline) = .ok t ∧
      (t.effect = .ReplyBarrierResult false ↔ known = false) ∧
      (t.effect = .ReplyBarrierResult true ↔ known = true ∧ clients \ here = ∅) ∧
      (t.next.phase = .Waiting ↔ known = true ∧ clients \ here ≠ ∅) ∧
      (t.next.phase = .Waiting → t.effect = .ArmTimeout deadline ∧
        t.next.barrier = barrier ∧ t.next.deadline_nanos = deadline) := by
  simp only [ne_eq, ← nobody_missing_iff counts]
  cases known <;> simp [idle, holds]; each_branch

-- Conductor.scala:615-617.
theorem duplicate_node_always_faults (s : BarrierMachine) (known : Bool) :
    s.step (.RegisterNode known) =
      .ok { next := s, effect := if known then .RaiseFault .DuplicateNode else .Noop } := by
  cases known <;> simp

-- Conductor.scala:618-624. Only the end of a client fails, and only while others wait.
theorem lost_client_faults_iff_somebody_waits (s : BarrierMachine) (known : Bool) :
    ∃ t, s.step (.ClientDisconnected known) = .ok t ∧ t.next = s ∧
      (t.effect = .RaiseFault .ClientLost ↔ s.phase = .Waiting ∧ known = true) ∧
      (t.effect ≠ .RaiseFault .ClientLost → t.effect = .Noop) := by
  cases known <;> cases h : s.phase <;> simp [h]

-- Conductor.scala:651-652,667-668.
theorem wrong_barrier_always_faults (s : BarrierMachine) (barrier : U32) (known : Bool)
    (registered arrived deadline : U64) (waiting : s.phase = .Waiting) (wrong : barrier ≠ s.barrier) :
    let fault := Result.ok { next := s, effect := .RaiseFault .WrongBarrier }
    s.step (.EnterBarrier barrier known registered arrived deadline) = fault ∧
      s.step (.FailBarrier barrier) = fault := by
  simp [waiting, wrong]

-- Conductor.scala:653-660. The deadline is the earlier one of both, and the timer starts again
-- only for an earlier one.
theorem deadline_only_gets_shorter (s : BarrierMachine) (known : Bool)
    (registered arrived deadline : U64) (waiting : s.phase = .Waiting) :
    ∃ t, s.step (.EnterBarrier s.barrier known registered arrived deadline) = .ok t ∧
      t.next.deadline_nanos.val = min s.deadline_nanos.val deadline.val ∧
      (t.next.phase = .Waiting → (t.effect = .ReArmTimeout deadline ↔ deadline.val < s.deadline_nanos.val) ∧
        (t.effect ≠ .ReArmTimeout deadline → t.effect = .Noop)) := by
  simp [waiting]; each_branch

-- Conductor.scala:653,676-686. The barrier opens exactly when no registered client is missing.
-- `here` are the clients that have arrived, with those of the connection that enters.
theorem barrier_completes_iff_nobody_is_missing {Client : Type} [DecidableEq Client]
    {clients here : Finset Client} (s : BarrierMachine) (known : Bool) (registered arrived deadline : U64)
    (waiting : s.phase = .Waiting) (counts : Counts clients here registered arrived) :
    ∃ t, s.step (.EnterBarrier s.barrier known registered arrived deadline) = .ok t ∧
      (t.effect = .CompleteBarrier ↔ here ≠ ∅ ∧ clients \ here = ∅) ∧
      (t.next.phase = .Waiting ↔ here ≠ ∅ ∧ clients \ here ≠ ∅) := by
  simp only [ne_eq, ← nobody_missing_iff counts, ← nobody_arrived_iff counts]
  simp [waiting]; each_branch

-- Conductor.scala:661-666,676-686. Of a waiting barrier: the last arrived client leaves in silence,
-- and the others pass once nobody is missing. `clients` and `here` are those who stay.
theorem remove_from_waiting {Client : Type} [DecidableEq Client] {clients here : Finset Client}
    (s : BarrierMachine) (registered arrived : U64) (waiting : s.phase = .Waiting)
    (counts : Counts clients here registered arrived) :
    ∃ t, s.step (.RemoveClient true registered arrived) = .ok t ∧
      (t.effect = .CancelTimeout ↔ here = ∅) ∧
      (t.effect = .CompleteBarrier ↔ here ≠ ∅ ∧ clients \ here = ∅) ∧
      (t.next.phase = .Idle ↔ here = ∅ ∨ clients \ here = ∅) ∧
      (t.next.phase = .Waiting → t.next = s ∧ t.effect = .Noop) := by
  simp only [ne_eq, ← nobody_missing_iff counts, ← nobody_arrived_iff counts]
  simp [waiting]; each_branch

-- Conductor.scala:661-663.
theorem remove_of_an_unknown_client_is_ignored (s : BarrierMachine) (registered arrived : U64)
    (waiting : s.phase = .Waiting) :
    s.step (.RemoveClient false registered arrived) = .ok { next := s, effect := .Noop } := by
  simp [waiting]

-- Conductor.scala:640-642. `clients` are those from before the removal of `gone`.
theorem idle_remove_faults_iff_nobody_was_registered {Client : Type} [DecidableEq Client]
    (clients : Finset Client) (gone : Client) (s : BarrierMachine) (registered arrived : U64)
    (idle : s.phase = .Idle) (left : registered.val = (clients.erase gone).card) :
    ∃ t, s.step (.RemoveClient (decide (gone ∈ clients)) registered arrived) = .ok t ∧ t.next = s ∧
      (t.effect = .RaiseFault .BarrierEmpty ↔ clients = ∅) ∧ (clients ≠ ∅ → t.effect = .Noop) := by
  by_cases known : gone ∈ clients
  · have some_client : clients ≠ ∅ := Finset.ne_empty_of_mem known
    simp [idle, known, some_client]
  · have none_left : registered = 0#u64 ↔ clients = ∅ := by
      rw [UScalar.eq_equiv, left, Finset.erase_eq_of_notMem known]
      simp
    by_cases nobody : clients = ∅
    · simp [idle, none_left.mpr nobody, nobody]
    · have some_left : registered ≠ 0#u64 := fun zero => nobody (none_left.mp zero)
      simp [idle, known, some_left, nobody]

-- Conductor.scala:667-671. An idle coordinator has no function for either event.
theorem failed_and_late_barriers_fault (s : BarrierMachine) :
    (s.phase = .Waiting →
      s.step (.FailBarrier s.barrier) = .ok { next := s, effect := .RaiseFault .FailedBarrier } ∧
      s.step .StateTimeout = .ok { next := s, effect := .RaiseFault .BarrierTimeout }) ∧
    (s.phase = .Idle → s.step .StateTimeout = .ok { next := s, effect := .Unhandled } ∧
      ∀ barrier, s.step (.FailBarrier barrier) = .ok { next := s, effect := .Unhandled }) := by
  constructor <;> intro phase <;> simp [phase]

-- Conductor.scala:485-497. `others` is the number of the clients that are registered already.
theorem startup_releases_exactly_with_the_last_participant (gate : StartupGate) (others : U32) :
    ∃ next outcome, gate.register false others = .ok (next, outcome) ∧
      (outcome = .ReleaseAll ↔ others.val + 1 = gate.initial_participants.val) ∧
      (outcome = .Admit ↔ gate.initial_participants.val = 0) ∧
      (outcome = .Wait → next = gate) ∧
      (outcome ≠ .Wait → next.initial_participants = 0#u32) := by
  by_cases over : gate.initial_participants = 0#u32
  · simp [over]
  · have left := UScalar.sub_equiv gate.initial_participants 1#u32
    cases rest : gate.initial_participants - 1#u32 <;> simp [rest] at left
    · simp [over, rest]
      split <;> simp_all
    · scalar_tac

-- Conductor.scala:485-490. A duplicate ends the startup for all clients, but only once.
theorem duplicate_during_startup_fails_all (gate : StartupGate) (others : U32) :
    ∃ next outcome, gate.register true others = .ok (next, outcome) ∧
      next.initial_participants = 0#u32 ∧
      (outcome = .RejectAll ↔ gate.initial_participants.val > 0) ∧
      (outcome = .RejectNew ↔ gate.initial_participants.val = 0) := by
  simp; each_branch

end RemoteTestConductorBarrier.Proofs
