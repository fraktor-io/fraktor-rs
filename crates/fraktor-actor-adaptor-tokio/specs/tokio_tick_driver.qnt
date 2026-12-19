// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room boundary specification for `TokioTickDriver`
// (`crates/fraktor-actor-adaptor-tokio/src/scheduler.rs`).
//
// Responsibility split with `tokio_tick_shutdown.qnt`:
// - `tokio_tick_shutdown.qnt` covers cross-crate integration in `fraktor-actor`
//   (`port_contract/tick_shutdown_replay.rs`): single-caller shutdown during
//   step/sleep/before-step and `ActorSystem::drive_async` idle cancellation.
// - `tokio_tick_driver.qnt` specifies the `TokioTickDriver` unit boundary itself:
//   1. `start` / `drive` (`Advanced`, `Sleep`, `Stopped`, panic) / `close` / `shutdown` / `Drop`
//      lifecycle transitions.
//   2. `TickTask::Running -> TickTask::Finished(Result<(), Arc<JoinError>>)` idempotency
//      so repeated `shutdown()` calls observe the cached outcome.
//   3. Concurrent and cancelled `shutdown()` retries preserving the `JoinHandle`.
//   4. Panic propagation from `spawn_blocking` via `resume_unwind` into `JoinError`.
//
// Rust-specific transitions (#2176):
//   (1) in-flight : `shutdown()` begun, cancelled or raced while a step runs
//       (`concurrentAndCancelledShutdownRetryTest`, `LoseJoinOnCancel`).
//   (2) dropped before completion : the driver dropped while its task sleeps;
//       the drop closes the scheduler and wakes the task (`DropKeepsOpen`).
//   (3) re-entry : a step closes the driver from inside `next_tick` (on the
//       blocking pool); the driver takes no further step and exits
//       (`StepAfterReentrantClose`). The port's `close` promises that a step
//       already started may finish after it returns, so a close from inside
//       the step must neither block nor be lost.
module tokio_tick_driver {
  type DriverPhase = Idle | InStep | Sleeping | Exited
  type TaskOutcome = Pending | CompletedOk | CompletedPanic
  type TaskSlot = Running | FinishedOk | FinishedPanic
  type FaultMode = Clean | LoseJoinOnCancel | SwallowPanic | MutateCachedOutcome | DropKeepsOpen | StepAfterReentrantClose

  type State = {
    mode: FaultMode,
    driverPhase: DriverPhase,
    taskOutcome: TaskOutcome,
    taskSlot: TaskSlot,
    schedulerClosed: bool,
    stopNotified: bool,
    dropped: bool,
    stepPanicked: bool,
    joinHandleLost: bool,
    shutdownWaitFailed: bool,
    stepsCompleted: int,
    activeShutdowns: int,
    shutdownOkCount: int,
    shutdownPanicCount: int,
    stepBegunAfterClose: bool,
  }

  var s: State

  action initWith(mode: FaultMode): bool = s' = {
    mode: mode,
    driverPhase: Idle,
    taskOutcome: Pending,
    taskSlot: Running,
    schedulerClosed: false,
    stopNotified: false,
    dropped: false,
    stepPanicked: false,
    joinHandleLost: false,
    shutdownWaitFailed: false,
    stepsCompleted: 0,
    activeShutdowns: 0,
    shutdownOkCount: 0,
    shutdownPanicCount: 0,
    stepBegunAfterClose: false,
  }

  action init = initWith(Clean)
  action initLoseJoinOnCancel = initWith(LoseJoinOnCancel)
  action initSwallowPanic = initWith(SwallowPanic)
  action initMutateCachedOutcome = initWith(MutateCachedOutcome)
  action initDropKeepsOpen = initWith(DropKeepsOpen)
  action initStepAfterReentrantClose = initWith(StepAfterReentrantClose)

  action beginStep = all {
    s.driverPhase == Idle,
    not(s.schedulerClosed),
    s.stepsCompleted < 2,
    s' = { ...s, driverPhase: InStep },
  }

  action stepAdvanced = all {
    s.driverPhase == InStep,
    s' = { ...s, driverPhase: Idle, stepsCompleted: s.stepsCompleted + 1 },
  }

  // (3) The step closes the driver from inside `next_tick` and reports that
  // it advanced. The driver checks the close before another step and exits;
  // the broken mode starts the next step regardless.
  action stepClosesDriver = all {
    s.driverPhase == InStep,
    not(s.dropped),
    s' = {
      ...s,
      driverPhase: if (s.mode == StepAfterReentrantClose) InStep else Idle,
      schedulerClosed: true,
      stopNotified: true,
      stepsCompleted: s.stepsCompleted + 1,
      stepBegunAfterClose: s.mode == StepAfterReentrantClose,
    },
  }

  action stepSleeps = all {
    s.driverPhase == InStep,
    s' = { ...s, driverPhase: Sleeping, stepsCompleted: s.stepsCompleted + 1 },
  }

  action stepStopped = all {
    s.driverPhase == InStep,
    s' = {
      ...s,
      driverPhase: Exited,
      taskOutcome: CompletedOk,
      stepsCompleted: s.stepsCompleted + 1,
    },
  }

  action stepPanics = all {
    s.driverPhase == InStep,
    s' = {
      ...s,
      driverPhase: Exited,
      stepPanicked: true,
      taskOutcome: if (s.mode == SwallowPanic) CompletedOk else CompletedPanic,
    },
  }

  action sleepElapsed = all {
    s.driverPhase == Sleeping,
    not(s.schedulerClosed),
    s' = { ...s, driverPhase: Idle },
  }

  action closeDriver = all {
    not(s.dropped),
    not(s.schedulerClosed),
    s' = { ...s, schedulerClosed: true, stopNotified: true },
  }

  action dropDriver = all {
    not(s.dropped),
    s.activeShutdowns == 0,
    val closes = s.mode != DropKeepsOpen
    s' = { ...s, dropped: true, schedulerClosed: s.schedulerClosed or closes, stopNotified: s.stopNotified or closes },
  }

  action exitOnClosedIdle = all {
    s.driverPhase == Idle,
    s.schedulerClosed,
    s' = { ...s, driverPhase: Exited, taskOutcome: CompletedOk },
  }

  action wakeSleeper = all {
    s.driverPhase == Sleeping,
    s.schedulerClosed,
    s.stopNotified,
    s' = { ...s, driverPhase: Exited, taskOutcome: CompletedOk, stopNotified: false },
  }

  action beginShutdown = all {
    not(s.dropped),
    s.activeShutdowns < 2,
    s' = {
      ...s,
      schedulerClosed: true,
      stopNotified: true,
      activeShutdowns: s.activeShutdowns + 1,
    },
  }

  action cancelShutdown = all {
    s.activeShutdowns > 0,
    s.taskSlot == Running,
    s' = {
      ...s,
      activeShutdowns: s.activeShutdowns - 1,
      joinHandleLost: s.joinHandleLost or (s.mode == LoseJoinOnCancel),
    },
  }

  action completeShutdown = all {
    s.activeShutdowns > 0,
    s.driverPhase == Exited,
    if (s.joinHandleLost) {
      s' = {
        ...s,
        activeShutdowns: s.activeShutdowns - 1,
        shutdownWaitFailed: true,
      }
    } else if (s.taskSlot == Running) {
      if (s.taskOutcome == CompletedPanic) {
        s' = {
          ...s,
          activeShutdowns: s.activeShutdowns - 1,
          taskSlot: FinishedPanic,
          shutdownPanicCount: s.shutdownPanicCount + 1,
        }
      } else {
        s' = {
          ...s,
          activeShutdowns: s.activeShutdowns - 1,
          taskSlot: FinishedOk,
          shutdownOkCount: s.shutdownOkCount + 1,
        }
      }
    } else if (s.taskSlot == FinishedPanic) {
      if (s.mode == MutateCachedOutcome) {
        s' = {
          ...s,
          activeShutdowns: s.activeShutdowns - 1,
          taskSlot: FinishedOk,
          shutdownOkCount: s.shutdownOkCount + 1,
        }
      } else {
        s' = {
          ...s,
          activeShutdowns: s.activeShutdowns - 1,
          shutdownPanicCount: s.shutdownPanicCount + 1,
        }
      }
    } else {
      s' = {
        ...s,
        activeShutdowns: s.activeShutdowns - 1,
        shutdownOkCount: s.shutdownOkCount + 1,
      }
    },
  }

  action step = any {
    beginStep,
    stepAdvanced,
    stepClosesDriver,
    stepSleeps,
    stepStopped,
    stepPanics,
    sleepElapsed,
    closeDriver,
    dropDriver,
    exitOnClosedIdle,
    wakeSleeper,
    beginShutdown,
    cancelShutdown,
    completeShutdown,
    all { s.driverPhase == Exited, s.activeShutdowns == 0, s' = s },
  }

  val joinedImpliesExited = (s.taskSlot != Running) implies (s.driverPhase == Exited)
  val closeWakesSleep = (s.driverPhase == Sleeping and s.schedulerClosed) implies s.stopNotified
  val panicPropagated =
    s.stepPanicked implies (s.taskOutcome != CompletedOk and s.taskSlot != FinishedOk and s.shutdownOkCount == 0)
  val finishedOutcomeIdempotent =
    (s.taskSlot == FinishedOk implies (s.taskOutcome == CompletedOk and s.shutdownPanicCount == 0))
      and (s.taskSlot == FinishedPanic implies (s.taskOutcome == CompletedPanic and s.shutdownOkCount == 0))
  val cancelPreservesJoin = not(s.joinHandleLost) and not(s.shutdownWaitFailed)
  val dropClosesScheduler = s.dropped implies s.schedulerClosed
  val noStepAfterClose = not(s.stepBegunAfterClose)
  val invariant =
    joinedImpliesExited
      and closeWakesSleep
      and panicPropagated
      and finishedOutcomeIdempotent
      and cancelPreservesJoin
      and dropClosesScheduler
      and noStepAfterClose

  run advanceSleepAndShutdownIdempotentTest =
    init
      .then(beginStep)
      .then(stepAdvanced)
      .then(beginStep)
      .then(stepSleeps)
      .then(beginShutdown)
      .then(wakeSleeper)
      .then(completeShutdown)
      .then(beginShutdown)
      .then(completeShutdown)
      .expect(invariant and s.taskSlot == FinishedOk and s.shutdownOkCount == 2)

  run concurrentShutdownBothCompleteTest =
    init
      .then(beginStep)
      .then(beginShutdown)
      .then(beginShutdown)
      .then(stepStopped)
      .then(completeShutdown)
      .then(completeShutdown)
      .expect(invariant and s.taskSlot == FinishedOk and s.shutdownOkCount == 2)

  run concurrentAndCancelledShutdownRetryTest =
    init
      .then(beginStep)
      .then(beginShutdown)
      .then(beginShutdown)
      .then(cancelShutdown)
      .then(cancelShutdown)
      .then(stepStopped)
      .then(beginShutdown)
      .then(completeShutdown)
      .then(beginShutdown)
      .then(completeShutdown)
      .expect(invariant and s.taskSlot == FinishedOk and s.shutdownOkCount == 2)

  run panicPropagatesIdempotentlyTest =
    init
      .then(beginStep)
      .then(stepPanics)
      .then(beginShutdown)
      .then(completeShutdown)
      .then(beginShutdown)
      .then(completeShutdown)
      .expect(invariant and s.taskSlot == FinishedPanic and s.shutdownPanicCount == 2)

  run dropClosesSleepingDriverTest =
    init
      .then(beginStep)
      .then(stepSleeps)
      .then(dropDriver)
      .then(wakeSleeper)
      .expect(invariant and s.dropped and s.driverPhase == Exited)

  run reentrantCloseEndsTheDriverTest =
    init
      .then(beginStep)
      .then(stepClosesDriver)
      .then(exitOnClosedIdle)
      .then(beginShutdown)
      .then(completeShutdown)
      .expect(invariant and s.driverPhase == Exited and s.taskSlot == FinishedOk and s.stepsCompleted == 1)

  run loseJoinOnCancelControlTest =
    initLoseJoinOnCancel
      .then(beginStep)
      .then(beginShutdown)
      .then(cancelShutdown)
      .then(stepStopped)
      .then(beginShutdown)
      .then(completeShutdown)
      .expect(not(cancelPreservesJoin) and not(invariant))

  run swallowPanicControlTest =
    initSwallowPanic
      .then(beginStep)
      .then(stepPanics)
      .then(beginShutdown)
      .then(completeShutdown)
      .expect(not(panicPropagated) and not(invariant))

  run mutateCachedOutcomeControlTest =
    initMutateCachedOutcome
      .then(beginStep)
      .then(stepPanics)
      .then(beginShutdown)
      .then(completeShutdown)
      .then(beginShutdown)
      .then(completeShutdown)
      .expect(not(finishedOutcomeIdempotent) and not(invariant))

  run dropKeepsOpenControlTest =
    initDropKeepsOpen
      .then(beginStep)
      .then(stepSleeps)
      .then(dropDriver)
      .expect(not(dropClosesScheduler) and not(invariant))

  run stepAfterReentrantCloseControlTest =
    initStepAfterReentrantClose
      .then(beginStep)
      .then(stepClosesDriver)
      .expect(not(noStepAfterClose) and not(invariant))
}
