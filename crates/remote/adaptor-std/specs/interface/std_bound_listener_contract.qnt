// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The listener of a transport, from its start to the end of its address. Both listeners keep to it, the one over
// `std::net` and the one over Tokio.
//
// A peer can connect as soon as the listener is bound, and waits until the listener listens. `unbind` frees the
// address before it answers. A listener that is dropped frees it as well, and answers nobody. Neither of them needs
// anything new from the operating system: a process without a free file descriptor gets rid of its listener, too.
// Pekko wakes its selector for that, which opens no connection.
//
// The listener hands its connections out one after the other, and cannot let go of the address while the acceptor has
// one of them (`Busy`). An `unbind` in this time waits, and so does every other one. All of them are answered together,
// and only once the address is free. That holds for a call of the acceptor itself, too. A listener that is dropped
// meanwhile answers those who wait as well.
//
// Left out: the limits of a batch and the pull mode, which the port does not have, a selector without room for a
// connection, and an `accept` that fails. A thread that panics or does not start is in the unit tests of the listener.
// Pekko hands each connection to an actor of its own, so its listener is busy with a connection for a moment only.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:46-164, actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:255-297, stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:93-103, stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:184-196, remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:495-517
// spec: actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala:38-83, actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala:119-127, stream-tests/src/test/scala/org/apache/pekko/stream/io/TcpSpec.scala:716-723
// Differences: none.
module std_bound_listener_contract {
  // fraktor-added: bound of the connections of one listener.
  pure val MAX_CONNECTIONS = 3

  // fraktor-added: bound of the calls that come too late.
  pure val MAX_LATE_CALLS = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:98-133
  type Phase = Bound | Listening | Unbinding | Unbound | Dropping | Dropped

  // fraktor-added: whether the acceptor has a connection that it has not come back with.
  type Acceptor = Idle | Busy

  // fraktor-added: whether the process can open one more file or socket.
  type Descriptors = Available | Exhausted

  // fraktor-added: what the owner and the peers of the listener see. `accepted` counts the connections that the
  // acceptor got, `waiting` those that it will get. `answers` counts the calls of `unbind` that are answered, `asked`
  // those that still wait, and `refusals` the calls of `listen` that failed.
  type State = {
    phase: Phase,
    acceptor: Acceptor,
    waiting: int,
    accepted: int,
    asked: int,
    answers: int,
    refusals: int,
    isAddressTaken: bool,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:66-82
  pure val initial: State = {
    phase: Bound,
    acceptor: Idle,
    waiting: 0,
    accepted: 0,
    asked: 0,
    answers: 0,
    refusals: 0,
    isAddressTaken: true,
  }

  // fraktor-added: the listener can still get connections.
  pure def isOpen(s: State): bool = s.phase.in(Set(Bound, Listening))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:105-107
  pure def listening(s: State): State =
    { ...s, phase: Listening, accepted: s.accepted + s.waiting, waiting: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:135-149
  pure def connected(s: State): State =
    if (s.phase == Listening and s.acceptor == Idle) { ...s, accepted: s.accepted + 1 }
    else { ...s, waiting: s.waiting + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:190-196
  pure def freed(s: State, phase: Phase): State = {
    ...s,
    phase: phase,
    acceptor: Idle,
    waiting: 0,
    asked: 0,
    answers: s.answers + s.asked,
    isAddressTaken: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:120-133
  pure def unbound(s: State): State = freed({ ...s, asked: s.asked + 1 }, Unbound)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:93-103
  pure def unbinding(s: State): State = { ...s, phase: Unbinding, waiting: 0, asked: s.asked + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:154-163
  pure def dropped(s: State): State =
    if (s.acceptor == Busy) { ...s, phase: Dropping, waiting: 0 } else freed(s, Dropped)

  // fraktor-added: what waits for the acceptor goes on when it comes back.
  pure def resumed(s: State): State =
    if (s.phase == Unbinding) freed(s, Unbound)
    else if (s.phase == Dropping) freed(s, Dropped)
    else { ...listening(s), acceptor: Idle }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:66-82
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:99-107
  action listen: bool = all { state.phase == Bound, state' = listening(state) }

  // fraktor-added: a second call changes nothing.
  action listenAgain: bool = all { state.phase == Listening, state' = state }

  // fraktor-added: an unbound listener does not listen again.
  action listenTooLate: bool = all {
    state.phase.in(Set(Unbinding, Unbound)),
    state.refusals < MAX_LATE_CALLS,
    state' = { ...state, refusals: state.refusals + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala:69-83
  action connect: bool = all {
    isOpen(state),
    state.accepted + state.waiting < MAX_CONNECTIONS,
    state' = connected(state),
  }

  // fraktor-added: a peer whose connection the acceptor keeps for a while.
  action occupyAcceptor: bool = all {
    state.phase == Listening,
    state.acceptor == Idle,
    state.accepted + state.waiting < MAX_CONNECTIONS,
    state' = { ...connected(state), acceptor: Busy },
  }

  // fraktor-added: the acceptor comes back.
  action releaseAcceptor: bool = all { state.acceptor == Busy, state' = resumed(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:120-133
  action unbind: bool = {
    // The replay takes the descriptors away for the time of the call. The outcome is the same.
    nondet descriptors = Set(Available, Exhausted).oneOf()
    all { isOpen(state), state' = if (state.acceptor == Busy) unbinding(state) else unbound(state) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:93-103
  action unbindAgain: bool = all {
    state.phase.in(Set(Unbinding, Unbound)),
    state.asked + state.answers <= MAX_LATE_CALLS,
    state' = if (state.phase == Unbinding) unbinding(state) else unbound(state),
  }

  // fraktor-added: the acceptor unbinds its own listener, before it comes back.
  action unbindFromAcceptor: bool = all {
    state.phase.in(Set(Listening, Unbinding)),
    state.acceptor == Busy,
    state.asked <= MAX_LATE_CALLS,
    state' = unbinding(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:154-163
  action dropListener: bool = {
    nondet descriptors = Set(Available, Exhausted).oneOf()
    all { not(state.phase.in(Set(Dropping, Dropped))), state' = dropped(state) }
  }

  // fraktor-added: the owner binds another listener after a dropped one.
  action bindAnother: bool = all { state.phase == Dropped, state' = initial }

  // fraktor-added: a call of `unbind` after `listen`, on any thread but that of the acceptor.
  action callUnbind: bool = all { state.phase != Bound, any { unbind, unbindAgain } }

  // fraktor-added: the rest. A random walk takes it as one action, so that the acceptor has time to get busy and calls
  // of `unbind` have time to meet.
  action callOther: bool = any { listenAgain, listenTooLate, unbind, dropListener, bindAnother }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    listen,
    connect,
    occupyAcceptor,
    releaseAcceptor,
    unbindFromAcceptor,
    callUnbind,
    callOther,
  }

  // fraktor-added: negative control, the listener of #3832. Without a free descriptor nothing wakes the thread that
  // accepts, so `unbind` waits for it without an end, and the address stays taken.
  action mutantUnbindHangs: bool = all {
    state.phase == Listening,
    state' = { ...state, phase: Unbound },
  }

  // fraktor-added: negative control, the other half of #3832. The thread outlives its listener with the address.
  action mutantDropLeaks: bool = all {
    state.phase == Listening,
    state' = { ...state, phase: Dropped },
  }

  // fraktor-added: negative control, an `unbind` that answers before the address is free.
  action mutantUnbindKeepsAddress: bool = all {
    isOpen(state),
    state' = { ...unbound(state), isAddressTaken: true },
  }

  // fraktor-added: negative control, a listener that forgets the peers that came before it listened.
  action mutantForgetWaiting: bool = all {
    state.phase == Bound,
    state.waiting > 0,
    state' = { ...listening(state), accepted: state.accepted },
  }

  // fraktor-added: negative control, the listener of #3896. A caller that is not the first is answered at once, while
  // the first one still waits for the address.
  action mutantAnswerSecondCallerEarly: bool = all {
    state.phase == Unbinding,
    state.answers <= MAX_LATE_CALLS,
    state' = { ...state, answers: state.answers + 1 },
  }

  // fraktor-added: negative control, the other half of #3896. The acceptor is answered inside of its own call.
  action mutantAnswerAcceptorEarly: bool = all {
    state.phase == Listening,
    state.acceptor == Busy,
    state' = { ...state, phase: Unbinding, waiting: 0, answers: state.answers + 1 },
  }

  // fraktor-added: negative control, a drop that forgets those who wait for the address.
  action mutantForgetAsked: bool = all {
    state.phase == Unbinding,
    state' = { ...freed(state, Dropped), asked: state.asked, answers: state.answers },
  }

  // fraktor-added: the walks of `mutantUnbindHangs`.
  action mutantStepUnbindHangs: bool = any { listen, connect, mutantUnbindHangs }

  // fraktor-added: the walks of `mutantDropLeaks`.
  action mutantStepDropLeaks: bool = any { listen, connect, mutantDropLeaks }

  // fraktor-added: the walks of `mutantUnbindKeepsAddress`.
  action mutantStepUnbindKeepsAddress: bool = any { listen, connect, mutantUnbindKeepsAddress }

  // fraktor-added: the walks of `mutantForgetWaiting`.
  action mutantStepForgetWaiting: bool = any { connect, mutantForgetWaiting }

  // fraktor-added: a peer that waits, and an `unbind`, while the acceptor is busy.
  action whileBusy: bool = all { state.acceptor == Busy, any { connect, unbind } }

  // fraktor-added: the walks of `mutantAnswerSecondCallerEarly`.
  action mutantStepAnswerSecondCallerEarly: bool = any {
    listen,
    occupyAcceptor,
    whileBusy,
    mutantAnswerSecondCallerEarly,
  }

  // fraktor-added: the walks of `mutantAnswerAcceptorEarly`.
  action mutantStepAnswerAcceptorEarly: bool = any {
    listen,
    occupyAcceptor,
    all { state.acceptor == Busy, connect },
    mutantAnswerAcceptorEarly,
  }

  // fraktor-added: the walks of `mutantForgetAsked`.
  action mutantStepForgetAsked: bool = any { listen, occupyAcceptor, whileBusy, mutantForgetAsked }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:255-272
  val freesTheAddress: bool = state.isAddressTaken iff state.phase.in(Set(Bound, Listening, Unbinding, Dropping))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala:119-127
  val answersUnbind: bool = and {
    state.phase == Unbound implies state.answers > 0,
    isOpen(state) implies state.asked + state.answers == 0,
    state.phase == Unbinding implies state.asked > 0,
    not(state.isAddressTaken) implies state.asked == 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/TcpSpec.scala:716-723
  val answersWithAFreeAddress: bool = state.answers > 0 implies not(state.isAddressTaken)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:135-149
  val keepsNobodyWaiting: bool = state.waiting > 0 implies
    (state.phase == Bound or (state.phase == Listening and state.acceptor == Busy))

  // fraktor-added: only the acceptor holds up the end of a listener.
  val waitsForTheAcceptor: bool = and {
    state.phase.in(Set(Unbinding, Dropping)) implies state.acceptor == Busy,
    state.acceptor == Busy implies state.phase.in(Set(Listening, Unbinding, Dropping)),
  }

  // fraktor-added: the rules above together.
  val invariant: bool = and {
    freesTheAddress,
    answersUnbind,
    answersWithAFreeAddress,
    keepsNobodyWaiting,
    waitsForTheAcceptor,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala:49-83
  run acceptsThePeersTest = init
    .then(connect).then(connect).expect(state.waiting == 2 and state.accepted == 0 and invariant)
    .then(listen).expect(state.waiting == 0 and state.accepted == 2 and invariant)
    .then(listenAgain).then(connect).expect(state.accepted == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala:119-127
  run unbindFreesTheAddressTest = init
    .then(listen).then(unbind).expect(state.answers == 1 and not(state.isAddressTaken) and invariant)
    .then(unbindAgain).then(listenTooLate)
    .expect(state.answers == 2 and state.refusals == 1 and not(state.isAddressTaken) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:154-163
  run dropFreesTheAddressTest = init
    .then(listen).then(connect).then(dropListener)
    .expect(state.answers == 0 and state.accepted == 1 and not(state.isAddressTaken) and invariant)
    .then(bindAnother).expect(state == initial and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TcpStages.scala:93-103
  run everyUnbindWaitsForTheAddressTest = init
    .then(listen).then(occupyAcceptor).then(connect).expect(state.waiting == 1 and invariant)
    .then(unbind).then(unbindAgain).then(listenTooLate)
    .expect(state.asked == 2 and state.answers == 0 and state.isAddressTaken and invariant)
    .then(releaseAcceptor)
    .expect(state.asked == 0 and state.answers == 2 and state.accepted == 1 and invariant)
    .expect(not(state.isAddressTaken))

  // fraktor-added: the acceptor gets no answer before it comes back.
  run unbindFromAcceptorWaitsTest = init
    .then(listen).then(occupyAcceptor).then(unbindFromAcceptor)
    .expect(state.asked == 1 and state.answers == 0 and state.isAddressTaken and invariant)
    .then(releaseAcceptor).expect(state.answers == 1 and not(state.isAddressTaken) and invariant)

  // fraktor-added: a drop answers those who wait, and an acceptor without an `unbind` just goes on.
  run dropAnswersWhoWaitsTest = init
    .then(listen).then(occupyAcceptor).then(connect).then(releaseAcceptor)
    .expect(state.phase == Listening and state.accepted == 2 and invariant)
    .then(occupyAcceptor).then(unbind).then(dropListener)
    .expect(state.asked == 1 and state.isAddressTaken and invariant)
    .then(releaseAcceptor).expect(state.phase == Dropped and state.answers == 1 and invariant)

  // fraktor-added: an `unbind` that hangs breaks both promises.
  run mutantUnbindHangsTest = init
    .then(listen).then(mutantUnbindHangs).expect(not(freesTheAddress) and not(answersUnbind))

  // fraktor-added: a thread that outlives its listener keeps the address.
  run mutantDropLeaksTest = init.then(listen).then(mutantDropLeaks).expect(not(freesTheAddress) and answersUnbind)

  // fraktor-added: an answer that comes too early leaves the address taken.
  run mutantUnbindKeepsAddressTest = init
    .then(listen).then(mutantUnbindKeepsAddress).expect(not(freesTheAddress) and answersUnbind)

  // fraktor-added: the second caller hears of an address that is still taken.
  run mutantAnswerSecondCallerEarlyTest = init
    .then(listen).then(occupyAcceptor).then(unbind).then(mutantAnswerSecondCallerEarly)
    .expect(not(answersWithAFreeAddress) and freesTheAddress and answersUnbind)

  // fraktor-added: the acceptor hears of an address that its own thread still holds.
  run mutantAnswerAcceptorEarlyTest = init
    .then(listen).then(occupyAcceptor).then(mutantAnswerAcceptorEarly)
    .expect(not(answersWithAFreeAddress) and freesTheAddress)

  // fraktor-added: nobody answers the caller, although the address is free.
  run mutantForgetAskedTest = init
    .then(listen).then(occupyAcceptor).then(unbind).then(mutantForgetAsked)
    .expect(not(answersUnbind) and freesTheAddress)
}
