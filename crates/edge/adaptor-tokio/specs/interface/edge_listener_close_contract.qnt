// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// When the addresses of a gateway or a hub are free for the next one.
//
// The actor closes its listeners before a watcher hears of its end. It does not wait for the runtime, which may have no
// worker free to drop the tasks that accept. A restart keeps the listeners, and a device that connected in the meantime
// is served once a worker is free.
//
// `stop` ends when the watcher has heard `Terminated`, and `restart` when the next instance has started. So `free` is
// what somebody who acts on that message meets.
//
// Pekko: no counterpart.
module edge_listener_close_contract {
  // fraktor-added: bound of the devices that wait for an answer. A gateway serves one connection at a time, so the
  // greetings of two of them could end each other.
  pure val MAX_WAITING = 1

  // fraktor-added: the addresses of the actor with the most listeners. A gateway has only the first.
  pure val DOORS = Set(0, 1)

  // fraktor-added: which actor owns the listeners.
  type Kind = Gateway | Hub

  // fraktor-added: life of the actor. A restarted one still serves.
  type Owner = Serving | Stopped

  // fraktor-added: whether the runtime has a worker for the tasks of the gateway.
  type Workers = Free | Busy

  // `waiting` devices have greeted, but nobody has accepted them. `free` addresses can be bound by somebody else.
  // fraktor-added: one record for what the devices and the next owner of the addresses can see.
  type State = {
    kind: Kind,
    owner: Owner,
    workers: Workers,
    waiting: int,
    greeted: int,
    served: int,
    turnedAway: int,
    free: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a hub in the replay has two listeners, and a gateway always has one.
  pure def listeners(kind: Kind): int = match kind {
    | Gateway => 1
    | Hub => 2
  }

  // fraktor-added: an actor that has just started.
  pure def started(kind: Kind): State = {
    kind: kind,
    owner: Serving,
    workers: Free,
    waiting: 0,
    greeted: 0,
    served: 0,
    turnedAway: 0,
    free: 0,
  }

  // fraktor-added: a device greets. Nobody accepts it while every worker is busy, and a closed listener refuses it.
  pure def withDevice(s: State): State = {
    pure val more = { ...s, greeted: s.greeted + 1 }
    if (s.owner == Stopped) { ...more, turnedAway: s.turnedAway + 1 }
    else if (s.workers == Busy) { ...more, waiting: s.waiting + 1 }
    else { ...more, served: s.served + 1 }
  }

  // fraktor-added: a worker is free again, and serves everyone who waits.
  pure def withWorker(s: State): State =
    { ...s, workers: Free, waiting: 0, served: s.served + s.waiting }

  // fraktor-added: the actor closes every listener, and nobody accepts the devices that wait.
  pure def closed(s: State): State =
    { ...s, owner: Stopped, waiting: 0, turnedAway: s.turnedAway + s.waiting, free: listeners(s.kind) }

  // fraktor-added: whether the actor runs.
  pure def isServing(s: State): bool = s.owner == Serving

  // fraktor-added: whether the end of the actor finds no worker for its tasks.
  pure def endsWhileBusy(s: State): bool = isServing(s) and s.workers == Busy

  // fraktor-added: whether a greeting leaves at most `MAX_WAITING` devices without an answer.
  pure def hasRoom(s: State): bool = endsWhileBusy(s) implies s.waiting < MAX_WAITING

  // fraktor-added: one of the two.
  action init: bool = {
    nondet kind = Set(Gateway, Hub).oneOf()
    state' = started(kind)
  }

  // fraktor-added: a gateway that listens.
  action initGateway: bool = state' = started(Gateway)

  // fraktor-added: a hub that listens on all its addresses.
  action initHub: bool = state' = started(Hub)

  // Every address answers in the same way, so the state does not keep the choice.
  // fraktor-added: a device greets one of the addresses.
  action greet: bool = {
    nondet door = DOORS.oneOf()
    all { hasRoom(state), door < listeners(state.kind), state' = withDevice(state) }
  }

  // fraktor-added: other work takes every worker of the runtime.
  action hold: bool = all { state.workers == Free, state' = { ...state, workers: Busy } }

  // fraktor-added: that work ends.
  action release: bool = all { state.workers == Busy, state' = withWorker(state) }

  // fraktor-added: the actor fails, and its parent restarts it. Nobody outside can tell.
  action restart: bool = all { isServing(state), state' = state }

  // fraktor-added: the actor stops, and its watcher hears of it.
  action stop: bool = all { isServing(state), state' = closed(state) }

  // fraktor-added: the next actor listens on the same addresses.
  action startAgain: bool = all {
    state.owner == Stopped,
    state' = { ...state, owner: Serving, free: 0 },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { greet, hold, release, restart, stop, startAgain }

  // fraktor-added: negative control, the actor before #3902. Its addresses are free only once a worker drops the tasks.
  action mutantStopHoldsTheAddresses: bool = all {
    endsWhileBusy(state),
    state' = { ...closed(state), free: 0 },
  }

  // fraktor-added: negative control, a hub closes only one of its listeners.
  action mutantStopClosesOneListener: bool = all {
    isServing(state) and state.kind == Hub,
    state' = { ...closed(state), free: 1 },
  }

  // fraktor-added: negative control, a listener that nobody accepts on keeps the devices that wait.
  action mutantStopKeepsTheWaiting: bool = all {
    isServing(state) and state.waiting > 0,
    state' = { ...closed(state), waiting: state.waiting, turnedAway: state.turnedAway },
  }

  // fraktor-added: negative control, a restart closes the listeners.
  action mutantRestartCloses: bool = all {
    isServing(state),
    state' = { ...state, free: listeners(state.kind) },
  }

  // fraktor-added: negative control, the task of an earlier instance has taken the wakeup of the listener.
  action mutantReleaseForgetsTheWaiting: bool = all {
    state.workers == Busy and state.waiting > 0,
    state' = { ...state, workers: Free },
  }

  // fraktor-added: negative control, a device that greets after the end waits for ever.
  action mutantGreetWaitsAfterStop: bool = all {
    state.owner == Stopped,
    state' = { ...state, greeted: state.greeted + 1, waiting: state.waiting + 1 },
  }

  // fraktor-added: walks that take the broken step where they can.
  action mutantStepStopHoldsTheAddresses: bool = any { step, mutantStopHoldsTheAddresses }

  // fraktor-added: walks that take the broken step where they can.
  action mutantStepStopClosesOneListener: bool = any { step, mutantStopClosesOneListener }

  // fraktor-added: walks that take the broken step where they can.
  action mutantStepStopKeepsTheWaiting: bool = any { step, mutantStopKeepsTheWaiting }

  // fraktor-added: walks that take the broken step where they can.
  action mutantStepRestartCloses: bool = any { step, mutantRestartCloses }

  // fraktor-added: walks that take the broken step where they can.
  action mutantStepReleaseForgetsTheWaiting: bool = any { step, mutantReleaseForgetsTheWaiting }

  // fraktor-added: walks that take the broken step where they can.
  action mutantStepGreetWaitsAfterStop: bool = any { step, mutantGreetWaitsAfterStop }

  // fraktor-added: every address is free once the watcher has heard of the end, also while every worker is busy.
  val aStoppedOwnerHoldsNoAddress: bool = state.owner == Stopped implies state.free == listeners(state.kind)

  // fraktor-added: a restart does not let go of an address.
  val aServingOwnerHoldsEveryAddress: bool = state.owner == Serving implies state.free == 0

  // fraktor-added: a device waits only for a worker, and only for an actor that listens.
  val nobodyIsForgotten: bool = state.waiting > 0 implies endsWhileBusy(state)

  // fraktor-added: every device is served, turned away, or waits, and only a closed listener turns it away.
  val everyGreetingIsAnswered: bool = and {
    state.greeted == state.served + state.turnedAway + state.waiting,
    state.waiting >= 0 and state.served >= 0 and state.turnedAway >= 0,
  }

  // fraktor-added: all promises.
  val invariant: bool = and {
    aStoppedOwnerHoldsNoAddress,
    aServingOwnerHoldsEveryAddress,
    nobodyIsForgotten,
    everyGreetingIsAnswered,
  }

  // fraktor-added: the defect of #3902. Every address is free although no worker has dropped a task.
  run theAddressesAreFreeWhileEveryWorkerIsBusyTest = initHub
    .then(hold).expect(state.free == 0 and invariant)
    .then(stop).expect(state.free == 2 and state.workers == Busy and invariant)

  // fraktor-added: the next gateway can be bound before a worker is free.
  run theNextGatewayTakesTheAddressOverTest = initGateway
    .then(hold).then(greet).then(stop).expect(state.turnedAway == 1 and state.free == 1 and invariant)
    .then(startAgain).then(greet).expect(state.waiting == 1 and state.free == 0 and invariant)
    .then(release).expect(state.served == 1 and state.turnedAway == 1 and invariant)

  // fraktor-added: a device that connects around a restart is served.
  run aRestartKeepsTheListenersTest = initHub
    .then(hold).then(greet).then(restart).expect(state.free == 0 and state.waiting == 1 and invariant)
    .then(release).expect(state.served == 1 and invariant)
    .then(greet).expect(state.served == 2 and invariant)

  // fraktor-added: a stopped actor refuses devices, whether a worker is free or not.
  run aStoppedOwnerRefusesDevicesTest = initGateway
    .then(stop).then(greet).then(hold).then(greet)
    .expect(state.turnedAway == 2 and state.waiting == 0 and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantStopHoldsTheAddressesTest = initGateway
    .then(hold).then(mutantStopHoldsTheAddresses)
    .expect(not(aStoppedOwnerHoldsNoAddress))

  // fraktor-added: the negative control breaks the invariant.
  run mutantStopClosesOneListenerTest = initHub
    .then(mutantStopClosesOneListener)
    .expect(not(aStoppedOwnerHoldsNoAddress))

  // fraktor-added: the negative control breaks the invariant.
  run mutantStopKeepsTheWaitingTest = initGateway
    .then(hold).then(greet).then(mutantStopKeepsTheWaiting)
    .expect(not(nobodyIsForgotten))

  // fraktor-added: the negative control breaks the invariant.
  run mutantRestartClosesTest = initHub.then(mutantRestartCloses).expect(not(aServingOwnerHoldsEveryAddress))

  // fraktor-added: the negative control breaks the invariant.
  run mutantReleaseForgetsTheWaitingTest = initGateway
    .then(hold).then(greet).then(mutantReleaseForgetsTheWaiting)
    .expect(not(nobodyIsForgotten))

  // fraktor-added: the negative control breaks the invariant.
  run mutantGreetWaitsAfterStopTest = initGateway
    .then(stop).then(mutantGreetWaitsAfterStop)
    .expect(not(nobodyIsForgotten))
}
