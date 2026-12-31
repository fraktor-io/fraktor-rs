// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The listener of a transport over `std::net`, from its start to the end of its address.
//
// A peer can connect as soon as the listener is bound, and waits until the listener listens. `unbind` frees the
// address before it answers. A listener that is dropped frees it as well, and answers nobody. Neither of them needs
// anything new from the operating system: a process without a free file descriptor gets rid of its listener, too.
// Pekko wakes its selector for that, which opens no connection.
//
// Left out: the limits of a batch and the pull mode, which the port does not have, a selector without room for a
// connection, and an `accept` that fails. A thread that panics or does not start is in the unit tests of the listener.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:46-164, actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:255-297, remote/src/main/scala/org/apache/pekko/remote/artery/tcp/ArteryTcpTransport.scala:495-517
// spec: actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala:38-83, actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala:119-127
// Differences: none.
module std_bound_listener_contract {
  // fraktor-added: bound of the connections of one listener.
  pure val MAX_CONNECTIONS = 3

  // fraktor-added: bound of the calls that come too late.
  pure val MAX_LATE_CALLS = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:98-133
  type Phase = Bound | Listening | Unbound | Dropped

  // fraktor-added: whether the process can open one more file or socket.
  type Descriptors = Available | Exhausted

  // fraktor-added: what the owner and the peers of the listener see. `accepted` counts the connections that the
  // acceptor got, `waiting` those that it will get. `answers` counts the calls of `unbind` that came back, and
  // `refusals` the calls of `listen` that failed.
  type State = {
    phase: Phase,
    waiting: int,
    accepted: int,
    answers: int,
    refusals: int,
    isAddressTaken: bool,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:66-82
  pure val initial: State = {
    phase: Bound,
    waiting: 0,
    accepted: 0,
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
    if (s.phase == Listening) { ...s, accepted: s.accepted + 1 } else { ...s, waiting: s.waiting + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:120-133
  pure def unbound(s: State): State =
    { ...s, phase: Unbound, waiting: 0, answers: s.answers + 1, isAddressTaken: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:154-163
  pure def dropped(s: State): State = { ...s, phase: Dropped, waiting: 0, isAddressTaken: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:66-82
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:99-107
  action listen: bool = all { state.phase == Bound, state' = listening(state) }

  // fraktor-added: a second call changes nothing.
  action listenAgain: bool = all { state.phase == Listening, state' = state }

  // fraktor-added: an unbound listener does not listen again.
  action listenTooLate: bool = all {
    state.phase == Unbound,
    state.refusals < MAX_LATE_CALLS,
    state' = { ...state, refusals: state.refusals + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala:69-83
  action connect: bool = all {
    isOpen(state),
    state.accepted + state.waiting < MAX_CONNECTIONS,
    state' = connected(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:120-133
  action unbind: bool = {
    // The replay takes the descriptors away for the time of the call. The outcome is the same.
    nondet descriptors = Set(Available, Exhausted).oneOf()
    all { isOpen(state), state' = unbound(state) }
  }

  // fraktor-added: a second call has nothing to free, and comes back as well.
  action unbindAgain: bool = all {
    state.phase == Unbound,
    state.answers <= MAX_LATE_CALLS,
    state' = { ...state, answers: state.answers + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:154-163
  action dropListener: bool = {
    nondet descriptors = Set(Available, Exhausted).oneOf()
    all { state.phase != Dropped, state' = dropped(state) }
  }

  // fraktor-added: the owner binds another listener after a dropped one.
  action bindAnother: bool = all { state.phase == Dropped, state' = initial }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    listen,
    listenAgain,
    listenTooLate,
    connect,
    unbind,
    unbindAgain,
    dropListener,
    bindAnother,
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

  // fraktor-added: the walks of `mutantUnbindHangs`.
  action mutantStepUnbindHangs: bool = any { listen, connect, mutantUnbindHangs }

  // fraktor-added: the walks of `mutantDropLeaks`.
  action mutantStepDropLeaks: bool = any { listen, connect, mutantDropLeaks }

  // fraktor-added: the walks of `mutantUnbindKeepsAddress`.
  action mutantStepUnbindKeepsAddress: bool = any { listen, connect, mutantUnbindKeepsAddress }

  // fraktor-added: the walks of `mutantForgetWaiting`.
  action mutantStepForgetWaiting: bool = any { connect, mutantForgetWaiting }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:255-272
  val freesTheAddress: bool = state.isAddressTaken iff isOpen(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala:119-127
  val answersUnbind: bool = and {
    state.phase == Unbound implies state.answers > 0,
    isOpen(state) implies state.answers == 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:135-149
  val keepsNobodyWaiting: bool = state.waiting > 0 implies state.phase == Bound

  // fraktor-added: the rules above together.
  val invariant: bool = and { freesTheAddress, answersUnbind, keepsNobodyWaiting }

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

  // fraktor-added: an `unbind` that hangs breaks both promises.
  run mutantUnbindHangsTest = init
    .then(listen).then(mutantUnbindHangs).expect(not(freesTheAddress) and not(answersUnbind))

  // fraktor-added: a thread that outlives its listener keeps the address.
  run mutantDropLeaksTest = init.then(listen).then(mutantDropLeaks).expect(not(freesTheAddress) and answersUnbind)

  // fraktor-added: an answer that comes too early leaves the address taken.
  run mutantUnbindKeepsAddressTest = init
    .then(listen).then(mutantUnbindKeepsAddress).expect(not(freesTheAddress) and answersUnbind)
}
