/-
Proofs about `PoolTicketPhase` (`crates/actor/kernel-domain/src/executor/pool_ticket_phase.rs`,
#2889), against the Spec translated from `crates/actor/kernel/specs/impl/settle_ticket_impl.qnt`.
Every theorem holds for all phases and all answers, also for those that no walk of the model
reaches.

| `settle_ticket_impl.qnt` | theorem |
|---|---|
| `carries` | `carries_settle_refines` |
| `accepted`, `refused` | `answered_refines` |
| `serves` | `serves_offerer_refines` |
| `started` | `started_refines` |
| `gone` | `left_refines` |
| `runsOnItsOfferer` | `leaves_to_caller_refines` |
| any walk of one ticket | `walk_refines` |
| a call relies only on an accepted ticket that has not started | `a_carrying_ticket_is_accepted_and_not_started`, `a_ticket_never_carries_again` |
| `nothingIsForgotten`: a wait ends with a settle, or with a loss that leaves the mark | `only_a_start_or_a_loss_ends_a_wait` |
| the call that offers a ticket does its own work unless the ticket does it | `a_served_call_has_a_ticket_that_waits_or_runs` |
-/
import RestartHistory.Funs
import PoolTicketPhase.Spec

namespace PoolTicketPhase.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain
open PoolTicketPhase.Spec (Phase Event)

abbrev RustPhase := executor.pool_ticket_phase.PoolTicketPhase

/-- Abstraction from the extracted `PoolTicketPhase` to `Spec.Phase`. -/
def absPhase : RustPhase → Phase
  | .Offered => .offered
  | .StartedEarly => .startedEarly
  | .LeftEarly => .leftEarly
  | .Waiting => .waiting
  | .Over => .over

/- Informal: case split on the five phases; only `Waiting` answers `true`. -/
theorem carries_settle_refines (p : RustPhase) :
    executor.pool_ticket_phase.PoolTicketPhase.carries_settle p = ok (Spec.carries (absPhase p)) := by
  cases p <;> rfl

/- Informal: case split on the phases and the two answers. -/
theorem answered_refines (p : RustPhase) (accepted : Bool) :
    ∃ next, executor.pool_ticket_phase.PoolTicketPhase.answered p accepted = ok next ∧
      absPhase next = Spec.answered (absPhase p) accepted := by
  cases p <;> cases accepted <;> exact ⟨_, rfl, rfl⟩

/- Informal: case split on the phases and the two answers. -/
theorem serves_offerer_refines (p : RustPhase) (accepted : Bool) :
    executor.pool_ticket_phase.PoolTicketPhase.serves_offerer p accepted = ok (Spec.serves (absPhase p) accepted) := by
  cases p <;> cases accepted <;> rfl

/- Informal: case split on the phases. -/
theorem started_refines (p : RustPhase) :
    ∃ next, executor.pool_ticket_phase.PoolTicketPhase.started p = ok next ∧ absPhase next = Spec.started (absPhase p) := by
  cases p <;> exact ⟨_, rfl, rfl⟩

/- Informal: case split on the phases. -/
theorem left_refines (p : RustPhase) :
    ∃ next, executor.pool_ticket_phase.PoolTicketPhase.left p = ok next ∧ absPhase next = Spec.gone (absPhase p) := by
  cases p <;> exact ⟨_, rfl, rfl⟩

/- Informal: case split on the phases and on where the ticket runs. -/
theorem leaves_to_caller_refines (p : RustPhase) (byOfferer whileHanding : Bool) :
    executor.pool_ticket_phase.PoolTicketPhase.leaves_to_caller p byOfferer whileHanding =
      ok (Spec.leavesToCaller (absPhase p) byOfferer whileHanding) := by
  cases p <;> cases byOfferer <;> cases whileHanding <;> rfl

/-- One step of a ticket with the extracted functions. -/
def rustStep (p : RustPhase) : Event → Result RustPhase
  | .accept => executor.pool_ticket_phase.PoolTicketPhase.answered p true
  | .refuse => executor.pool_ticket_phase.PoolTicketPhase.answered p false
  | .start => executor.pool_ticket_phase.PoolTicketPhase.started p
  | .lose => executor.pool_ticket_phase.PoolTicketPhase.left p

/-- A walk of a ticket with the extracted functions. -/
def rustAfter : RustPhase → List Event → Result RustPhase
  | p, [] => ok p
  | p, e :: es => do
    let next ← rustStep p e
    rustAfter next es

/- Informal: each step refines the step of the model, by the theorems above. -/
theorem step_refines (p : RustPhase) (e : Event) :
    ∃ next, rustStep p e = ok next ∧ absPhase next = Spec.step (absPhase p) e := by
  cases e with
  | accept => exact answered_refines p true
  | refuse => exact answered_refines p false
  | start => exact started_refines p
  | lose => exact left_refines p

/- Informal: by induction on the events. So what follows about the model holds for the crate. -/
theorem walk_refines (es : List Event) (p : RustPhase) :
    ∃ last, rustAfter p es = ok last ∧ absPhase last = Spec.after (absPhase p) es := by
  induction es generalizing p with
  | nil => exact ⟨p, rfl, rfl⟩
  | cons e es ih =>
    obtain ⟨next, hstep, habs⟩ := step_refines p e
    obtain ⟨last, hlast, hend⟩ := ih next
    refine ⟨last, ?_, ?_⟩
    · simp [rustAfter, hstep, hlast]
    · rw [hend, habs]; rfl

/- Informal: a ticket that is past its offer and does not wait never comes to wait again. No event
leads back to `offered` or `waiting`, so this goes by induction on the events. -/
theorem a_ticket_never_carries_again (es : List Event) (p : Phase)
    (past : p ≠ .offered) (idle : Spec.carries p = false) :
    Spec.carries (Spec.after p es) = false := by
  induction es generalizing p with
  | nil => exact idle
  | cons e es ih =>
    apply ih
    · cases p <;> cases e <;> first | exact absurd rfl past | exact absurd idle (by decide) | decide
    · cases p <;> cases e <;> first | exact absurd rfl past | exact absurd idle (by decide) | decide

/- Informal: a ticket that still waits after some events has neither started nor been lost, since
each of the two ends the wait for good. -/
theorem a_wait_has_no_start_and_no_loss (es : List Event)
    (waits : Spec.carries (Spec.after .waiting es) = true) : Event.start ∉ es ∧ Event.lose ∉ es := by
  induction es with
  | nil => simp
  | cons e es ih =>
    cases e with
    | accept => simpa using ih waits
    | refuse => simpa using ih waits
    | start =>
      have never := a_ticket_never_carries_again es .over (by decide) (by decide)
      exact absurd (waits.symm.trans never) (by decide)
    | lose =>
      have never := a_ticket_never_carries_again es .over (by decide) (by decide)
      exact absurd (waits.symm.trans never) (by decide)

/- Informal: whatever has happened to an offered ticket, another call may rely on it only if the pool
has accepted it and it has neither started nor been lost. The first event must be the acceptance,
because every other one ends the offer without a wait. -/
theorem a_carrying_ticket_is_accepted_and_not_started (es : List Event)
    (carries : Spec.carries (Spec.after .offered es) = true) :
    Event.accept ∈ es ∧ Event.start ∉ es ∧ Event.lose ∉ es := by
  cases es with
  | nil => exact absurd carries (by decide)
  | cons e es =>
    cases e with
    | accept => simpa using a_wait_has_no_start_and_no_loss es carries
    | refuse =>
      have never := a_ticket_never_carries_again es .over (by decide) (by decide)
      exact absurd (carries.symm.trans never) (by decide)
    | start =>
      have never := a_ticket_never_carries_again es .startedEarly (by decide) (by decide)
      exact absurd (carries.symm.trans never) (by decide)
    | lose =>
      have never := a_ticket_never_carries_again es .leftEarly (by decide) (by decide)
      exact absurd (carries.symm.trans never) (by decide)

/- Informal: a ticket on which a call relies stops waiting only when it starts, and then it settles,
or when it is lost, and then the kernel leaves the mark. No answer of the pool ends the wait. -/
theorem only_a_start_or_a_loss_ends_a_wait (p : RustPhase) (e : Event) :
    ∃ next before now,
      rustStep p e = ok next ∧
      executor.pool_ticket_phase.PoolTicketPhase.carries_settle p = ok before ∧
      executor.pool_ticket_phase.PoolTicketPhase.carries_settle next = ok now ∧
      (before = true → (now = false ↔ e = .start ∨ e = .lose)) := by
  cases p <;> cases e <;> exact ⟨_, _, _, rfl, rfl, rfl, by decide⟩

/- Informal: a call that leaves its work to its own ticket has an accepted ticket that waits now, or
that a thread of the pool had started before the answer. -/
theorem a_served_call_has_a_ticket_that_waits_or_runs (p : RustPhase) (accepted : Bool) :
    ∃ served next,
      executor.pool_ticket_phase.PoolTicketPhase.serves_offerer p accepted = ok served ∧
      executor.pool_ticket_phase.PoolTicketPhase.answered p accepted = ok next ∧
      (served = true → accepted = true ∧ (next = .Waiting ∨ p = .StartedEarly)) := by
  cases p <;> cases accepted <;> exact ⟨_, _, rfl, rfl, by simp⟩

/- Informal: a ticket that waits settles the system on every thread that does not hand tasks over,
also on the one that has offered it. -/
theorem a_waiting_ticket_settles_on_any_pool_thread (byOfferer : Bool) :
    executor.pool_ticket_phase.PoolTicketPhase.leaves_to_caller .Waiting byOfferer false = ok false := by
  cases byOfferer <;> rfl

end PoolTicketPhase.Proofs
