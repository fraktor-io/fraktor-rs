// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// How `/system` runs as a real actor with a mailbox on
// `pekko.actor.internal-dispatcher`, coordinates termination hooks, closes
// function references under `/system`, and ends the system when `/user` or
// `/system` stops (#2446, #2543, #2656).
//
// Pekko v2.0.0:
// - `LocalActorRefProvider.SystemGuardian` (`ActorRefProvider.scala:338-381`,
//   `:593-606`) watches `/user`. On `Terminated(/user)`, it notifies all
//   registered termination hooks with `TerminationHook` and waits for each hook
//   to reply `TerminationHookDone` or terminate before stopping default loggers
//   and stopping itself.
// - `ActorSystemImpl.finalTerminate` (`ActorSystem.scala:1143-1148`) stops
//   `/user`. When `/user` finishes, `/system` runs on `internal-dispatcher` and
//   stops itself once hooks finish; `/` watches `/system` and finishes last,
//   completing `whenTerminated` without another caller (#2543).
// - `Children.initChild` / `stop` (`dungeon/Children.scala:313-314`,
//   `dungeon/FaultHandling.scala:180-212, 247-276`): once `/system` begins
//   stopping, new function references under `/system` are refused and every
//   existing child and function reference stops before `/system` finishes (#2656).
// - `Mailbox.processAllSystemMessages` (`dispatch/Mailbox.scala:226-295`):
//   system messages (`Terminate`, `DeathWatchNotification`) overtake queued
//   ordinary messages in `/system`'s mailbox.
//
// Changed on purpose:
// - The model abstracts multiple hooks to `{hookA}` and one child actor + one
//   function reference below `/system`, with a bounded ordinary queue so
//   state-space exploration stays small while covering `#2543`, `#2656`, hook
//   waiting, and system-message overtaking.
module system_guardian_impl {
  import system_guardian_rules as contract from "../../../bundle/specs/interface/system_termination_contract"

  type Input =
    | Init({ hasChild: bool })
    | RegisterHook
    | RegisterFunctionRef
    | QueueOrdinary
    | StopUser
    | StopSystem
    | AnswerHook
    | StopHook
    | ProcessSystemMailbox
    | ProcessChildStop
    | Idle

  type State = {
    phase: str,             // "Running" | "Terminating" | "Stopped"
    userStopped: bool,
    hookRegistered: bool,
    hookNotified: bool,
    functionRef: str,       // "Absent" | "Listed" | "Ended" | "Refused"
    childActor: str,        // "Running" | "Stopping" | "Gone"
    ordinaryQueued: int,
    systemPending: bool,
    systemOvertaken: bool,
    systemStopping: bool,
    systemStopped: bool,
    down: bool,
    lateFunctionRefAccepted: bool,
  }

  var input: Input
  var now: State
  var seen: contract::Contract

  pure def track(c: contract::Contract, s: State): contract::Contract =
    contract::observe(
      c,
      s.systemStopping,
      s.systemStopped,
      s.down,
      if (s.hookRegistered) 1 else 0,
      s.childActor == "Running",
      s.functionRef == "Listed",
      s.lateFunctionRefAccepted,
    )

  action apply(taken: Input, state: State): bool = all {
    input' = taken,
    now' = state,
    seen' = track(seen, state),
  }

  action initWith(hasChild: bool): bool = {
    val start: State = {
      phase: "Running",
      userStopped: false,
      hookRegistered: false,
      hookNotified: false,
      functionRef: "Absent",
      childActor: if (hasChild) "Running" else "Gone",
      ordinaryQueued: 0,
      systemPending: false,
      systemOvertaken: false,
      systemStopping: false,
      systemStopped: false,
      down: false,
      lateFunctionRefAccepted: false,
    }
    all {
      input' = Init({ hasChild: hasChild }),
      now' = start,
      seen' = track(contract::fresh, start),
    }
  }

  action init = {
    nondet hasChild = Set(true, false).oneOf()
    initWith(hasChild)
  }

  // Register a termination hook with `/system` while running.
  // Processes `/system`'s mailbox, draining any previously queued ordinary messages.
  action registerHook = all {
    now.phase == "Running",
    not(now.systemStopping),
    not(now.hookRegistered),
    apply(RegisterHook, { ...now, hookRegistered: true, ordinaryQueued: 0 }),
  }

  // Attempt to register a FunctionRef under `/system` (#2656).
  // Once `/system` has processed `Terminate` (waiting on its child or stopped),
  // registration is refused.
  action registerFunctionRef = all {
    now.functionRef == "Absent",
    not(now.systemStopping) or now.childActor == "Stopping" or now.systemStopped,
    val outcome = if (now.systemStopping or now.systemStopped) "Refused" else "Listed"
    apply(RegisterFunctionRef, { ...now, functionRef: outcome }),
  }

  // Enqueue an ordinary message ahead of an upcoming system message (or while
  // `/system` is suspended waiting for its child to stop).
  action queueOrdinary = all {
    not(now.systemStopped),
    not(now.systemStopping) or now.childActor == "Stopping",
    now.ordinaryQueued < 2,
    apply(QueueOrdinary, { ...now, ordinaryQueued: now.ordinaryQueued + 1 }),
  }

  // Stop `/user`: delivers `Terminated(/user)` (an ordinary message) to `/system`,
  // so any ordinary message already ahead of it is delivered normally before
  // `/system` transitions.
  action stopUser = all {
    not(now.userStopped),
    not(now.systemStopping),
    if (now.hookRegistered)
      apply(StopUser, {
        ...now,
        userStopped: true,
        phase: "Terminating",
        hookNotified: true,
        ordinaryQueued: 0,
      })
    else
      apply(StopUser, {
        ...now,
        userStopped: true,
        phase: "Stopped",
        systemPending: true,
        systemStopping: true,
        ordinaryQueued: 0,
        childActor: if (now.childActor == "Running") "Stopping" else now.childActor,
      }),
  }

  // Directly stop `/system` via system message `Terminate` (#2543, #2446):
  // `Terminate` enters the system queue ahead of any queued ordinary messages.
  action stopSystem = all {
    not(now.systemStopping),
    apply(StopSystem, {
      ...now,
      phase: "Stopped",
      hookRegistered: false,
      systemPending: true,
      systemStopping: true,
      childActor: if (now.childActor == "Running") "Stopping" else now.childActor,
    }),
  }

  // The registered hook answers `TerminationHookDone` (ordinary message) while `/system` waits.
  action answerHook = all {
    now.phase == "Terminating",
    now.hookRegistered,
    apply(AnswerHook, {
      ...now,
      phase: "Stopped",
      hookRegistered: false,
      systemPending: true,
      systemStopping: true,
      ordinaryQueued: 0,
      childActor: if (now.childActor == "Running") "Stopping" else now.childActor,
    }),
  }

  // The registered hook terminates instead of answering (`Terminated(hook)` is ordinary).
  action stopHook = all {
    now.hookRegistered,
    not(now.systemStopping),
    if (now.phase == "Terminating")
      apply(StopHook, {
        ...now,
        phase: "Stopped",
        hookRegistered: false,
        systemPending: true,
        systemStopping: true,
        ordinaryQueued: 0,
        childActor: if (now.childActor == "Running") "Stopping" else now.childActor,
      })
    else
      apply(StopHook, { ...now, hookRegistered: false, ordinaryQueued: 0 }),
  }

  // The child actor below `/system` finishes stopping and notifies `/system`.
  action processChildStop = all {
    now.childActor == "Stopping",
    apply(ProcessChildStop, { ...now, childActor: "Gone" }),
  }

  // `/system`'s mailbox processes its pending `Terminate` system message ahead
  // of queued ordinary messages (`Mailbox.scala:226-295`), closes its function
  // refs (#2656), finishes once no child remains, and lets `/` complete the end
  // (#2543).
  action processSystemMailbox = all {
    now.systemStopping,
    not(now.systemStopped),
    now.childActor == "Gone",
    val overtook = now.ordinaryQueued > 0
    apply(ProcessSystemMailbox, {
      ...now,
      systemPending: false,
      systemOvertaken: now.systemOvertaken or overtook,
      ordinaryQueued: 0,
      functionRef: if (now.functionRef == "Listed") "Ended" else now.functionRef,
      systemStopped: true,
      down: true,
    }),
  }

  action idle = all {
    now.down,
    apply(Idle, now),
  }

  action step = any {
    registerHook,
    registerFunctionRef,
    queueOrdinary,
    stopUser,
    stopSystem,
    answerHook,
    stopHook,
    processChildStop,
    processSystemMailbox,
    idle,
  }

  // Defect actions for negative-control runs.
  action registerFunctionRefBugAcceptedLate = all {
    now.functionRef == "Absent",
    now.systemStopping,
    apply(RegisterFunctionRef, { ...now, functionRef: "Listed", lateFunctionRefAccepted: true }),
  }

  action stopUserBugSkipsHookNotify = all {
    not(now.userStopped),
    now.hookRegistered,
    apply(StopUser, { ...now, userStopped: true, phase: "Terminating", hookNotified: false }),
  }

  action stopUserBugIgnoresPendingHook = all {
    not(now.userStopped),
    now.hookRegistered,
    apply(StopUser, {
      ...now,
      userStopped: true,
      phase: "Stopped",
      systemStopping: true,
      systemStopped: true,
      down: true,
    }),
  }

  action processSystemMailboxBugOrdinaryFirst = all {
    now.systemStopping,
    not(now.systemStopped),
    now.childActor == "Gone",
    now.ordinaryQueued > 0,
    apply(ProcessSystemMailbox, {
      ...now,
      systemPending: false,
      systemOvertaken: false,
      ordinaryQueued: 0,
      functionRef: if (now.functionRef == "Listed") "Ended" else now.functionRef,
      systemStopped: true,
      down: true,
    }),
  }

  invariant contractKept = contract::contractHolds(seen)
  val hooksNotifiedWhenTerminating = (now.phase == "Terminating") implies (now.hookNotified and now.hookRegistered)
  val noStopWhileHookPending = now.systemStopping implies not(now.hookRegistered)
  val functionRefClosedBeforeEnd = now.systemStopped implies (now.functionRef != "Listed")
  val childGoneBeforeEnd = now.systemStopped implies (now.childActor == "Gone")
  val systemOvertakesOrdinary = (now.systemStopped and input == ProcessSystemMailbox) implies (now.ordinaryQueued == 0)

  val invariant = and {
    contractKept,
    hooksNotifiedWhenTerminating,
    noStopWhileHookPending,
    functionRefClosedBeforeEnd,
    childGoneBeforeEnd,
    systemOvertakesOrdinary,
  }

  // #2543: stopping an empty `/user` ends the system through `/system` and `/`.
  run stopOfAnEmptyUserGuardianEndsTheSystemTest =
    initWith(false)
      .then(stopUser)
      .then(processSystemMailbox)
      .expect(now.down and now.systemStopped and invariant)

  // #2543: stopping an empty `/system` ends the system.
  run stopOfAnEmptySystemGuardianEndsTheSystemTest =
    initWith(false)
      .then(stopSystem)
      .then(processSystemMailbox)
      .expect(now.down and now.systemStopped and invariant)

  // #2656: a function reference registered after `/system` starts stopping is refused.
  run functionThatComesAfterTheStopIsRefusedTest =
    initWith(true)
      .then(stopSystem)
      .then(registerFunctionRef)
      .expect(now.functionRef == "Refused" and invariant)
      .then(processChildStop)
      .then(processSystemMailbox)
      .expect(now.down and invariant)

  // #2656: an existing function reference under `/system` closes before `/system` ends.
  run functionRefClosesBeforeSystemEndsTest =
    initWith(true)
      .then(registerFunctionRef)
      .expect(now.functionRef == "Listed")
      .then(stopUser)
      .then(processChildStop)
      .then(processSystemMailbox)
      .expect(now.functionRef == "Ended" and now.down and invariant)

  // Hooks delay `/system` stop until `TerminationHookDone` arrives.
  run hooksDelayStopUntilAllDoneTest =
    initWith(false)
      .then(registerHook)
      .then(stopUser)
      .expect(now.phase == "Terminating" and now.hookNotified and not(now.down) and invariant)
      .then(answerHook)
      .then(processSystemMailbox)
      .expect(now.down and invariant)

  // System messages overtake queued ordinary messages in `/system`'s mailbox (#2446).
  run systemMessageOvertakesOrdinaryInGuardianMailboxTest =
    initWith(false)
      .then(queueOrdinary)
      .then(stopSystem)
      .then(processSystemMailbox)
      .expect(now.systemOvertaken and now.down and invariant)

  // Negative controls: each breaks one rule of the invariant.
  run bugLateFunctionRefAcceptedTest =
    initWith(true)
      .then(stopSystem)
      .then(registerFunctionRefBugAcceptedLate)
      .expect(not(contractKept) and not(invariant))

  run bugHookNotNotifiedTest =
    initWith(false)
      .then(registerHook)
      .then(stopUserBugSkipsHookNotify)
      .expect(not(hooksNotifiedWhenTerminating) and not(invariant))

  run bugSystemStopsWhileHookPendingTest =
    initWith(false)
      .then(registerHook)
      .then(stopUserBugIgnoresPendingHook)
      .expect(not(noStopWhileHookPending) and not(invariant))

  run bugOrdinaryOvertakesSystemMessageTest =
    initWith(false)
      .then(queueOrdinary)
      .then(stopSystem)
      .then(processSystemMailboxBugOrdinaryFirst)
      .expect(not(now.systemOvertaken))
}
