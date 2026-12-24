// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Copyright (c) 2026 fraktor-rs contributors
//
// Clean-room model of the step order when a fatal error leaves an actor run
// across all three execution paths (caller's drive `run_task`, pool ticket
// `run_ticket_task`, calling-thread `drain_calling_thread`) (#2639; Pekko
// v2.0.0 `dispatch/Mailbox.scala:262-272`,
// `actor/ActorSystem.scala:875-898,1335-1363`).
//
// Required unwind order:
//   1. `releaseTurn`: give `/user`'s turn back while `fatalMarked` is false
//      so another thread can decide a second child's failure.
//   2. `markFatal`: mark the system fatal while `inFrame` is still true so
//      another thread cannot close the system and lose callbacks before the
//      mark is recorded.
//   3. `leaveFrame`: leave the run frame after `fatalMarked` is true.
//   4. `handleError`: handle the escaped fatal delivery.
module fatal_run_end {
  type Step = InRun | TurnReleased | Marked | FrameLeft | Handled

  var phase: Step
  var userTurnHeld: bool
  var fatalMarked: bool
  var inFrame: bool
  var secondChildDecided: bool
  var callbacksRan: int
  var systemClosed: bool

  action init = all {
    phase' = InRun,
    userTurnHeld' = true,
    fatalMarked' = false,
    inFrame' = true,
    secondChildDecided' = false,
    callbacksRan' = 0,
    systemClosed' = false,
  }

  action releaseTurn = all {
    phase == InRun,
    phase' = TurnReleased,
    userTurnHeld' = false,
    fatalMarked' = fatalMarked,
    inFrame' = inFrame,
    secondChildDecided' = secondChildDecided,
    callbacksRan' = callbacksRan,
    systemClosed' = systemClosed,
  }

  action otherDecidesSecondChild = all {
    not(userTurnHeld),
    not(fatalMarked),
    not(secondChildDecided),
    phase' = phase,
    userTurnHeld' = userTurnHeld,
    fatalMarked' = fatalMarked,
    inFrame' = inFrame,
    secondChildDecided' = true,
    callbacksRan' = callbacksRan,
    systemClosed' = systemClosed,
  }

  action markFatal = all {
    phase == TurnReleased,
    phase' = Marked,
    userTurnHeld' = userTurnHeld,
    fatalMarked' = true,
    inFrame' = inFrame,
    secondChildDecided' = secondChildDecided,
    callbacksRan' = callbacksRan,
    systemClosed' = systemClosed,
  }

  action leaveFrame = all {
    phase == Marked,
    phase' = FrameLeft,
    userTurnHeld' = userTurnHeld,
    fatalMarked' = fatalMarked,
    inFrame' = false,
    secondChildDecided' = secondChildDecided,
    callbacksRan' = callbacksRan,
    systemClosed' = systemClosed,
  }

  action handleError = all {
    phase == FrameLeft,
    phase' = Handled,
    userTurnHeld' = userTurnHeld,
    fatalMarked' = fatalMarked,
    inFrame' = false,
    secondChildDecided' = secondChildDecided,
    callbacksRan' = if (systemClosed) callbacksRan else callbacksRan + 1,
    systemClosed' = true,
  }

  action step = any {
    releaseTurn,
    otherDecidesSecondChild,
    markFatal,
    leaveFrame,
    handleError,
  }

  val turnReleasedBeforeFatalMark =
    fatalMarked implies not(userTurnHeld)

  val fatalMarkedBeforeFrameLeft =
    not(inFrame) implies fatalMarked

  val callbacksRunOnceWhenHandled =
    phase == Handled implies callbacksRan == 1

  val invariant = all {
    turnReleasedBeforeFatalMark,
    fatalMarkedBeforeFrameLeft,
    callbacksRunOnceWhenHandled,
  }

  run orderedFatalRunEndTest =
    init
      .then(releaseTurn).expect(not(userTurnHeld) and not(fatalMarked) and inFrame and invariant)
      .then(otherDecidesSecondChild).expect(secondChildDecided and invariant)
      .then(markFatal).expect(fatalMarked and inFrame and invariant)
      .then(leaveFrame).expect(not(inFrame) and fatalMarked and invariant)
      .then(handleError).expect(systemClosed and callbacksRan == 1 and invariant)
}
