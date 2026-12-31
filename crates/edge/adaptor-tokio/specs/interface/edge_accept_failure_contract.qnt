// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a gateway does when the operating system refuses to hand over a connection.
//
// A failed `accept` leaves the listener ready, so a gateway that tries again at once never lets go of its thread. It
// reports the failure and rests instead. Only a connection that its device gave up is no failure of the listener: the
// next connection is tried at once, and nothing is reported.
//
// Time passes in steps that are longer than half a rest and shorter than a whole one, so a rest ends with the second
// step. The other steps take no time. `accepted`, `failed` and `reports` tell what the last step brought.
//
// Pekko: no counterpart.
module edge_accept_failure_contract {
  // fraktor-added: steps of time that a rest takes.
  pure val REST = 2

  // fraktor-added: bound of the devices that wait or have yet to greet. The constrained profile lets 4 of them wait.
  pure val MAX_DEVICES = 2

  // fraktor-added: what the operating system answers. `AbortsNext` fails one try, `Exhausted` every one.
  type Fault = NoFault | AbortsNext | Exhausted

  // fraktor-added: what the gateway does. A rest has the steps that are left of it.
  type Gateway = Listening | Resting(int) | Stopped

  // fraktor-added: when the gateway tries again after a failure.
  type Retry = AtOnce | AfterRest

  // `waiting` devices are connected, but not accepted. `silent` ones are accepted, and have yet to greet. `quiet` is
  // the time since the last report, and `gap` the time between the last two, both up to `REST`.
  // fraktor-added: one record for what the devices, the log and the operating system can see.
  type State = {
    gateway: Gateway,
    fault: Fault,
    waiting: int,
    silent: int,
    accepted: int,
    failed: int,
    reports: int,
    quiet: int,
    gap: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a gateway that has just started.
  pure val initial: State = {
    gateway: Listening,
    fault: NoFault,
    waiting: 0,
    silent: 0,
    accepted: 0,
    failed: 0,
    reports: 0,
    quiet: REST,
    gap: REST,
  }

  // fraktor-added: the verdict of `EdgeAcceptFailure::retry`.
  pure def retryAfter(fault: Fault): Retry = if (fault == AbortsNext) AtOnce else AfterRest

  // fraktor-added: a step that brings nothing.
  pure def still(s: State): State = { ...s, accepted: 0, failed: 0, reports: 0 }

  // fraktor-added: the gateway accepts everyone who waits.
  pure def served(s: State): State =
    { ...s, gateway: Listening, waiting: 0, silent: s.silent + s.waiting, accepted: s.waiting }

  // fraktor-added: the gateway reports a failure and rests.
  pure def rested(s: State): State =
    { ...s, gateway: Resting(REST), failed: 1, reports: 1, quiet: 0, gap: s.quiet }

  // The listener is only tried while somebody waits.
  // fraktor-added: the gateway listens until nobody waits or a try fails for good.
  pure def tried(s: State): State = {
    pure val now = { ...still(s), gateway: Listening }
    if (s.waiting == 0) now
    else if (s.fault == NoFault) served(now)
    else match retryAfter(s.fault) {
      | AtOnce => { ...served(now), fault: NoFault, failed: 1 }
      | AfterRest => rested(now)
    }
  }

  // fraktor-added: a device connects. A gateway that rests does not look.
  pure def withDevice(s: State): State = {
    pure val more = { ...still(s), waiting: s.waiting + 1 }
    if (s.gateway == Listening) tried(more) else more
  }

  // fraktor-added: a step of time passes.
  pure def withTime(s: State): State = {
    pure val later = { ...still(s), quiet: if (s.quiet < REST) s.quiet + 1 else REST }
    match s.gateway {
      | Resting(left) => if (left > 1) { ...later, gateway: Resting(left - 1) } else tried(later)
      | _ => later
    }
  }

  // fraktor-added: whether the gateway runs.
  pure def isRunning(s: State): bool = s.gateway != Stopped

  // fraktor-added: whether a device that connects now meets a listener that fails for good.
  pure def meetsExhaustion(s: State): bool = s.gateway == Listening and s.fault == Exhausted

  // fraktor-added: whether the connection of a device that connects now is given up.
  pure def meetsAbort(s: State): bool = s.gateway == Listening and s.fault == AbortsNext

  // fraktor-added: whether there is room for one more device.
  pure def hasRoom(s: State): bool = s.waiting + s.silent < MAX_DEVICES

  // fraktor-added: a gateway without devices.
  action init: bool = state' = initial

  // fraktor-added: a device connects, and does not greet yet.
  action connect: bool = all { isRunning(state) and hasRoom(state), state' = withDevice(state) }

  // The connection has greeted, so the gateway serves it. That must not end a rest.
  // fraktor-added: a device that was accepted before greets.
  action greet: bool = all {
    isRunning(state) and state.silent > 0,
    state' = { ...still(state), silent: state.silent - 1 },
  }

  // fraktor-added: the process has no file descriptor left.
  action exhaust: bool = all {
    isRunning(state) and state.fault == NoFault,
    state' = { ...still(state), fault: Exhausted },
  }

  // fraktor-added: file descriptors are free again.
  action recover: bool = all {
    isRunning(state) and state.fault == Exhausted,
    state' = { ...still(state), fault: NoFault },
  }

  // fraktor-added: a device gives its connection up before the gateway accepts it.
  action abortNext: bool = all {
    isRunning(state) and state.fault == NoFault,
    state' = { ...still(state), fault: AbortsNext },
  }

  // fraktor-added: a step of time passes, also after the end.
  action timePasses: bool = state' = withTime(state)

  // fraktor-added: the gateway stops, also in the middle of a rest.
  action stop: bool = all { isRunning(state), state' = { ...still(state), gateway: Stopped } }

  // fraktor-added: what the operating system does.
  action faultStep: bool = any { exhaust, recover, abortNext }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { connect, greet, faultStep, timePasses, stop }

  // fraktor-added: the steps of a gateway that goes on.
  action runningStep: bool = any { connect, greet, faultStep, timePasses }

  // fraktor-added: the steps of a gateway that stops in the middle of a rest.
  action endingStep: bool = any { connect, exhaust, timePasses, all { state.gateway != Listening, stop } }

  // fraktor-added: negative control, the gateway before #3833. It tries again at once and tells nobody.
  action mutantConnectSpins: bool = all {
    meetsExhaustion(state) and hasRoom(state),
    state' = { ...still(state), waiting: state.waiting + 1, failed: 2 },
  }

  // fraktor-added: negative control, the gateway rests, but tells nobody.
  action mutantConnectUnreported: bool = all {
    meetsExhaustion(state) and hasRoom(state),
    state' = { ...withDevice(state), reports: 0 },
  }

  // fraktor-added: negative control, the gateway rests after a connection that was given up.
  action mutantConnectRestsAfterAbort: bool = all {
    meetsAbort(state) and hasRoom(state),
    state' = { ...rested({ ...state, waiting: state.waiting + 1 }), fault: NoFault, accepted: 0, reports: 0 },
  }

  // fraktor-added: negative control, a connection that was given up is reported.
  action mutantConnectReportsAbort: bool = all {
    meetsAbort(state) and hasRoom(state),
    state' = { ...withDevice(state), reports: 1 },
  }

  // fraktor-added: negative control, a greeting ends the rest.
  action mutantGreetEndsRest: bool = all {
    isRunning(state) and state.gateway != Listening and state.fault == Exhausted and state.silent > 0,
    state' = tried({ ...state, silent: state.silent - 1 }),
  }

  // fraktor-added: negative control, a rest is shorter than it must be.
  action mutantTimeEndsRestEarly: bool = all {
    state.gateway == Resting(REST) and state.fault == Exhausted,
    state' = tried({ ...withTime(state), gateway: Listening }),
  }

  // fraktor-added: negative control, a rest never ends.
  action mutantTimeRestsOn: bool = all {
    state.gateway == Resting(1) and state.fault == NoFault,
    state' = { ...withTime({ ...state, gateway: Listening }), gateway: Resting(1) },
  }

  // fraktor-added: negative control, a gateway that stopped in a rest tries once more.
  action mutantTimeTriesAfterStop: bool = all {
    state.gateway == Stopped and state.fault == Exhausted and state.waiting > 0,
    state' = { ...still(state), failed: 1, reports: 1 },
  }

  // fraktor-added: walks that take the broken step where they can.
  action mutantStepConnectSpins: bool = any { runningStep, mutantConnectSpins }

  // fraktor-added: walks that take the broken step where they can.
  action mutantStepConnectUnreported: bool = any { runningStep, mutantConnectUnreported }

  // fraktor-added: walks that take the broken step where they can.
  action mutantStepConnectRestsAfterAbort: bool = any { runningStep, mutantConnectRestsAfterAbort }

  // fraktor-added: walks that take the broken step where they can.
  action mutantStepConnectReportsAbort: bool = any { runningStep, mutantConnectReportsAbort }

  // fraktor-added: walks that take the broken step where they can.
  action mutantStepGreetEndsRest: bool = any { runningStep, mutantGreetEndsRest }

  // fraktor-added: walks that take the broken step where they can.
  action mutantStepTimeEndsRestEarly: bool = any { runningStep, mutantTimeEndsRestEarly }

  // fraktor-added: walks that take the broken step where they can.
  action mutantStepTimeRestsOn: bool = any { runningStep, mutantTimeRestsOn }

  // fraktor-added: walks that take the broken step where they can.
  action mutantStepTimeTriesAfterStop: bool = any { endingStep, mutantTimeTriesAfterStop }

  // fraktor-added: whether the gateway has just begun to rest.
  val hasJustRested: bool = state.gateway == Resting(REST) and state.quiet == 0

  // fraktor-added: a failure is reported when the gateway rests for it, and a connection that was given up is not.
  val everyFailureIsReported: bool = and {
    state.reports > 0 implies hasJustRested,
    state.failed > 0 and state.reports == 0 implies state.gateway == Listening and state.accepted > 0,
  }

  // fraktor-added: a listener that fails for good is tried once per rest.
  val triesAreBounded: bool = state.failed <= 1 and state.gap >= REST

  // fraktor-added: a rest ends after `REST` steps.
  val restsEnd: bool = match state.gateway {
    | Resting(left) => left > 0 and state.quiet + left == REST
    | _ => true
  }

  // fraktor-added: nobody waits for a gateway that listens.
  val nobodyIsForgotten: bool = state.gateway == Listening implies state.waiting == 0

  // fraktor-added: a gateway that has stopped tries nothing.
  val theEndIsFinal: bool =
    state.gateway == Stopped implies state.accepted == 0 and state.failed == 0 and state.reports == 0

  // fraktor-added: all promises.
  val invariant: bool = and {
    everyFailureIsReported,
    triesAreBounded,
    restsEnd,
    nobodyIsForgotten,
    theEndIsFinal,
  }

  // fraktor-added: the defect of #3833. The failure is reported, and the next try comes after a whole rest.
  run aPersistentFailureIsReportedOncePerRestTest = init
    .then(exhaust).then(connect).expect(state.failed == 1 and state.reports == 1 and invariant)
    .then(timePasses).expect(state.failed == 0 and state.reports == 0 and invariant)
    .then(timePasses).expect(state.failed == 1 and state.reports == 1 and invariant)

  // fraktor-added: a device that came in the meantime is accepted with the first one.
  run aGatewayRecoversAfterItsRestTest = init
    .then(exhaust).then(connect).then(connect).expect(state.failed == 0 and state.waiting == 2 and invariant)
    .then(recover).then(timePasses).expect(state.accepted == 0 and invariant)
    .then(timePasses).expect(state.accepted == 2 and state.reports == 0 and invariant)

  // fraktor-added: a connection that was given up costs no time.
  run anAbortedConnectionCostsNoRestTest = init
    .then(abortNext).then(connect)
    .expect(state.failed == 1 and state.accepted == 1 and state.reports == 0 and invariant)

  // fraktor-added: a rest goes on while another device greets.
  run aGreetingDoesNotEndARestTest = init
    .then(connect).then(exhaust).then(connect).expect(state.reports == 1 and invariant)
    .then(greet).expect(state.failed == 0 and state.gateway == Resting(REST) and invariant)
    .then(timePasses).then(timePasses).expect(state.failed == 1 and invariant)

  // fraktor-added: a gateway stops in the middle of a rest.
  run aRestDoesNotOutliveTheGatewayTest = init
    .then(exhaust).then(connect).then(stop).then(timePasses).then(timePasses)
    .expect(state.failed == 0 and state.reports == 0 and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantConnectSpinsTest = init.then(exhaust).then(mutantConnectSpins).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantConnectUnreportedTest = init.then(exhaust).then(mutantConnectUnreported).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantConnectRestsAfterAbortTest = init
    .then(abortNext).then(mutantConnectRestsAfterAbort)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantConnectReportsAbortTest = init.then(abortNext).then(mutantConnectReportsAbort).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantGreetEndsRestTest = init
    .then(connect).then(exhaust).then(connect).then(mutantGreetEndsRest)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantTimeEndsRestEarlyTest = init
    .then(exhaust).then(connect).then(mutantTimeEndsRestEarly)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantTimeRestsOnTest = init
    .then(exhaust).then(connect).then(recover).then(timePasses).then(mutantTimeRestsOn)
    .expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantTimeTriesAfterStopTest = init
    .then(exhaust).then(connect).then(stop).then(mutantTimeTriesAfterStop)
    .expect(not(invariant))
}
