import HeavyQueueGuard
import ClassicGracefulStopExample.Spec

/-! Translated from `crates/fraktor-actor/specs/classic_graceful_stop_example.qnt`:
* `stopDecision`: `stopsOn` holds for the worker while shutting down, and for no
  other target or phase.
* `job` and `handleCoordinator`: `forwards`, `refuses` and `afterShutdown`, which
  `forwardedAllJobs`, `refusedAllLateJobs` and `stopsAfterWorker` rest on.

The coordinator passes jobs on only while running and refuses them only while
shutting down, Shutdown moves it from running to shutting down and leaves the
other phases alone, and only the worker's Terminated stops it. -/

namespace ClassicGracefulStopExample

theorem stopsOnWorkerWhileShuttingDown : stopsOn .shuttingDown .worker = true := rfl

theorem staysOnOtherTargetWhileShuttingDown : stopsOn .shuttingDown .other = false := rfl

theorem staysWhileRunning (target : Target) : stopsOn .running target = false := by
  cases target <;> rfl

theorem stopsOnlyOnWorkerWhileShuttingDown (phase : Phase) (target : Target)
    (stops : stopsOn phase target = true) : phase = .shuttingDown ∧ target = .worker := by
  simpa [stopsOn] using stops

theorem forwardsOnlyWhileRunning (phase : Phase) : forwards phase = true ↔ phase = .running := by
  simp [forwards]

theorem refusesOnlyWhileShuttingDown (phase : Phase) :
    refuses phase = true ↔ phase = .shuttingDown := by
  simp [refuses]

theorem neverForwardsAndRefuses (phase : Phase) : ¬(forwards phase = true ∧ refuses phase = true) := by
  cases phase <;> simp [forwards, refuses]

theorem shutdownStartsShuttingDown : afterShutdown .running = .shuttingDown := rfl

theorem shutdownDoesNotStop (phase : Phase) : afterShutdown phase ≠ .stopped ∨ phase = .stopped := by
  cases phase <;> simp [afterShutdown]

theorem shutdownKeepsLaterPhases (phase : Phase) (later : phase ≠ .running) : afterShutdown phase = phase := by
  cases phase <;> simp_all [afterShutdown]

end ClassicGracefulStopExample
