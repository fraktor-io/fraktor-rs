/-
Proofs about `SchedulerThreadDecision::decide`
(`crates/actor/domain/src/actor_system/scheduler_thread_decision.rs`, #3601) against the definitions
of `Spec.lean`, which says where they come from.

Every theorem holds for all 32 inputs, or for all of those that its statement names. `decides_one`
shows that each input has exactly one decision, so no input is left out.
-/
import SchedulerThreadDecision.Funs
import SchedulerThreadDecision.Spec

namespace SchedulerThreadDecision.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain SchedulerThreadDecision.Spec

abbrev Input := actor_system.scheduler_thread_input.SchedulerThreadInput
abbrev Decision := actor_system.scheduler_thread_decision.SchedulerThreadDecision

/-- `decide` ends without a panic and with `decision`. -/
def Decides (input : Input) (decision : Decision) : Prop :=
  actor_system.scheduler_thread_decision.SchedulerThreadDecision.decide input = ok decision

/-- The platform and the application have all that a thread needs. -/
def CanRun (input : Input) : Prop :=
  ThreadCanRun input.platform_has_threads input.has_signals input.has_custom_clock
    input.platform_has_clock

/- Informal: only the wait of the host asks for the clock, and only the clock of the platform does. -/
theorem wakes_iff (signals custom platform : Bool) :
    (∃ sleep, WakesFor signals (Reads custom platform) sleep) ↔
      signals = true ∨ (custom = false ∧ platform = true) := by
  constructor
  · rintro ⟨_, h | h⟩
    · exact Or.inl h
    · cases h with
      | platform hcustom hplatform => exact Or.inr ⟨hcustom, hplatform⟩
  · rintro (h | ⟨hcustom, hplatform⟩)
    · exact ⟨.onSignals, .signals h⟩
    · exact ⟨.onHost, .host (.platform hcustom hplatform)⟩

/- Informal: `decide` has no branch that fails, and its answer is a function of the input. -/
theorem decides_one (input : Input) : ∃! decision, Decides input decision := by
  obtain ⟨threads, caller, signals, custom, platform⟩ := input
  cases threads <;> cases caller <;> cases signals <;> cases custom <;> cases platform <;>
    simp [Decides, actor_system.scheduler_thread_decision.SchedulerThreadDecision.decide]

/- Informal: a scheduler has a thread, as in Pekko, wherever one can run and the runtime does not
leave the time to the caller. By `wakes_iff` this is a statement about the five flags. -/
theorem start_iff (input : Input) :
    Decides input .Start ↔ input.caller_keeps_time = false ∧ CanRun input := by
  unfold CanRun ThreadCanRun
  rw [wakes_iff]
  obtain ⟨threads, caller, signals, custom, platform⟩ := input
  cases threads <;> cases caller <;> cases signals <;> cases custom <;> cases platform <;>
    simp [Decides, actor_system.scheduler_thread_decision.SchedulerThreadDecision.decide]

/- Informal: there is no third answer, so the caller moves every scheduler that has no thread. -/
theorem leave_iff (input : Input) :
    Decides input .LeaveToCaller ↔ input.caller_keeps_time = true ∨ ¬ CanRun input := by
  unfold CanRun ThreadCanRun
  rw [wakes_iff]
  obtain ⟨threads, caller, signals, custom, platform⟩ := input
  cases threads <;> cases caller <;> cases signals <;> cases custom <;> cases platform <;>
    simp [Decides, actor_system.scheduler_thread_decision.SchedulerThreadDecision.decide]

/- Informal: the runtime has the last word. Signals, clocks and threads change nothing. -/
theorem caller_keeps_time_outranks_all (threads signals custom platform : Bool) :
    Decides ⟨threads, true, signals, custom, platform⟩ .LeaveToCaller :=
  (leave_iff _).mpr (Or.inl rfl)

/- Informal: a platform like the JVM, with threads and a clock, gives every scheduler a thread that
goes by this clock, as in Pekko. -/
theorem platform_clock_starts (signals : Bool) :
    Decides ⟨true, false, signals, false, true⟩ .Start :=
  (start_iff _).mpr ⟨rfl, rfl, .onHost, .host (.platform rfl rfl)⟩

/- Informal: signals wake a thread whatever clock it reads. -/
theorem signals_start_by_any_clock (custom platform : Bool) :
    Decides ⟨true, false, true, custom, platform⟩ .Start :=
  (start_iff _).mpr ⟨rfl, rfl, .onSignals, .signals rfl⟩

/- Informal: the host does not know a clock of the application, so without signals nothing would wake
the thread, also where the platform has a clock as well. -/
theorem custom_clock_needs_signals (threads caller platform : Bool) :
    Decides ⟨threads, caller, false, true, platform⟩ .LeaveToCaller := by
  refine (leave_iff _).mpr (Or.inr ?_)
  rintro ⟨_, hwakes⟩
  rcases (wakes_iff _ _ _).mp hwakes with h | ⟨h, _⟩
  · exact Bool.false_ne_true h
  · exact Bool.false_ne_true h.symm

end SchedulerThreadDecision.Proofs
