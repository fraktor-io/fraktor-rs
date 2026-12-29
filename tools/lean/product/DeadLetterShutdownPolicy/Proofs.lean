import RestartHistory.Funs
import DeadLetterShutdownPolicy.Spec

/-! Proofs of `DeadLetterShutdownPolicy::{suppresses, stops_listener_first}` in
`crates/actor/domain/src/actor/dead_letter/dead_letter_shutdown_policy.rs`.

The statements come from
`crates/actor/kernel/specs/interface/dead_letters_during_shutdown_contract.qnt`, which cites
Apache Pekko v2.0.0:

| Contract | Theorem |
|---|---|
| `suppressedDuringShutdown` (`DeadLetterListener.scala:174-197`) | `suppresses_refines` |
| `stopsListenerFirst` (`ActorSystem.scala:1143-1148`) | `stops_listener_first_refines` |
| `aLoggingSystemLogsEveryLetter` (`DeadLetterListenerShutdownSpec.scala:124-135`) | `a_logging_system_logs_every_letter` |
| `aTerminatingRunSilences` (`DeadLetterListenerShutdownSpec.scala:106-122`) | `a_terminating_run_silences` |
| `onlyATerminatingRunSilences` (`DeadLetterListenerShutdownSpec.scala:137-183`) | `only_a_terminating_run_silences` |
| `theEndIsSilentUnlessLoggingIsOn` (`ActorSystem.scala:1146`) | `the_end_is_silent_unless_logging_is_on` |

Every theorem covers every setting and every state of the shutdown, without a hypothesis that
leaves an input out. The inputs are finite, so each proof goes through all of them.
-/

namespace DeadLetterShutdownPolicy.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain DeadLetterShutdownPolicy.Spec
open actor.dead_letter.dead_letter_shutdown_policy

/-- The Rust rule is `suppressedDuringShutdown` of the contract. -/
theorem suppresses_refines (logDuringShutdown : Bool) (shutdown : Shutdown) :
    DeadLetterShutdownPolicy.suppresses logDuringShutdown shutdown.toOption =
      ok (suppressedDuringShutdown logDuringShutdown shutdown) := by
  rcases shutdown with _ | terminates
  · rfl
  · cases terminates <;> cases logDuringShutdown <;> rfl

/-- Each input of the Rust rule stands for a state of the contract, so `suppresses_refines` leaves
no input out. -/
theorem every_input_is_a_shutdown (run : Option Bool) : ∃ shutdown : Shutdown, shutdown.toOption = run := by
  cases run with
  | none => exact ⟨.notStarted, rfl⟩
  | some terminates => exact ⟨.started terminates, rfl⟩

/-- The Rust rule is `stopsListenerFirst` of the contract. -/
theorem stops_listener_first_refines (logDuringShutdown : Bool) :
    DeadLetterShutdownPolicy.stops_listener_first logDuringShutdown =
      ok (stopsListenerFirst logDuringShutdown) := by
  cases logDuringShutdown <;> rfl

/-- With logging on, no shutdown silences the listener, and the end does not stop it first. -/
theorem a_logging_system_logs_every_letter (run : Option Bool) :
    DeadLetterShutdownPolicy.suppresses true run = ok false ∧
      DeadLetterShutdownPolicy.stops_listener_first true = ok false := by
  rcases run with _ | terminates
  · exact ⟨rfl, rfl⟩
  · cases terminates <;> exact ⟨rfl, rfl⟩

/-- A terminating run silences the listener exactly when logging is off. -/
theorem a_terminating_run_silences (logDuringShutdown : Bool) :
    DeadLetterShutdownPolicy.suppresses logDuringShutdown (some true) = ok true ↔
      logDuringShutdown = false := by
  cases logDuringShutdown <;> simp [DeadLetterShutdownPolicy.suppresses]

/-- Whatever the setting is, a silenced listener means that a run which terminates the system has
started. -/
theorem only_a_terminating_run_silences (logDuringShutdown : Bool) (run : Option Bool) :
    DeadLetterShutdownPolicy.suppresses logDuringShutdown run = ok true → run = some true := by
  rcases run with _ | terminates
  · simp [DeadLetterShutdownPolicy.suppresses]
  · cases terminates <;> cases logDuringShutdown <;> simp [DeadLetterShutdownPolicy.suppresses]

/-- The end stops the listener first exactly when logging is off. -/
theorem the_end_is_silent_unless_logging_is_on (logDuringShutdown : Bool) :
    DeadLetterShutdownPolicy.stops_listener_first logDuringShutdown = ok true ↔
      logDuringShutdown = false := by
  cases logDuringShutdown <;> simp [DeadLetterShutdownPolicy.stops_listener_first]

/-- A listener that logs while the system terminates parts from the rule. -/
theorem refutes_mutant_logs_while_terminating :
    DeadLetterShutdownPolicy.suppresses false (Shutdown.started true).toOption ≠
      ok (mutantLogsWhileTerminating false (.started true)) := by
  simp [DeadLetterShutdownPolicy.suppresses, Shutdown.toOption, mutantLogsWhileTerminating]

/-- A listener that every shutdown silences parts from the rule. -/
theorem refutes_mutant_silent_in_every_shutdown :
    DeadLetterShutdownPolicy.suppresses false (Shutdown.started false).toOption ≠
      ok (mutantSilentInEveryShutdown false (.started false)) := by
  simp [DeadLetterShutdownPolicy.suppresses, Shutdown.toOption, mutantSilentInEveryShutdown]

/-- An end that always stops the listener first parts from the rule. -/
theorem refutes_mutant_stops_the_logging_listener :
    DeadLetterShutdownPolicy.stops_listener_first true ≠ ok (mutantStopsTheLoggingListener true) := by
  simp [DeadLetterShutdownPolicy.stops_listener_first, mutantStopsTheLoggingListener]

/-- An end that never stops the listener first parts from the rule. -/
theorem refutes_mutant_keeps_the_listener :
    DeadLetterShutdownPolicy.stops_listener_first false ≠ ok (mutantKeepsTheListener false) := by
  simp [DeadLetterShutdownPolicy.stops_listener_first, mutantKeepsTheListener]

end DeadLetterShutdownPolicy.Proofs
