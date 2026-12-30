// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the users of `IO(UdpConnected)` see of a connection, which is a datagram socket with one peer.
//
// The model has one place for a connection, and one connection after the other in it. Every step is one message to
// an actor of the extension, or one answer of the host. A connection writes only when the host has room, so it has
// one try for each datagram. It keeps one datagram at most, and turns every other one down. It reads until nothing
// is there, whatever `receive-throughput` says. An empty datagram and a peer without a socket end a batch too.
//
// A connect to a name fails always. The name is looked up, and the connect uses the address without the answer.
//
// The host is a port, so it answers a connect and a close later, in a step of its own.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:36-192
// impl: actor/src/main/scala/org/apache/pekko/io/UdpConnectedManager.scala:24-33
// spec: actor-tests/src/test/scala/org/apache/pekko/io/UdpConnectedIntegrationSpec.scala:59-176
// Differences: the options of a user, below.
//
// CAUTION (2026-12-30, #3745): Pekko hands the socket to options that a user defines. `no_std` has no socket type
// that all hosts share, so `Connect` takes the standard options alone, and the transport applies them. An option
// that fails ends the attempt as in Pekko (`connect`, `connectBreaks`).
// Recorded in docs/pekko-differences/3745-io-user-defined-socket-option-hooks.yaml.
module udp_connected_contract {
  // fraktor-added: the bytes of one buffer. What does not fit is lost.
  pure val BUFFER = 2

  // fraktor-added: what comes before a batch. The longest list is longer than `receive-throughput` of the model.
  pure val ARRIVALS: Set[List[Arrival]] = Set(
    [Bytes(1)],
    [Bytes(3)],
    [Bytes(0)],
    [NoPeer],
    [Bytes(1), Bytes(1), Bytes(3), Bytes(1)],
    [Bytes(1), Bytes(0), Bytes(1)],
    [Bytes(1), NoPeer, Bytes(1)],
  )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:178-190
  pure val REFUSED: List[Notice] = [{ to: Commander, event: ConnectFailed }]

  // fraktor-added: a connection that waits for the host.
  pure val STARTED: State = { phase: Opening, pending: Nothing, inbox: [], isReading: false, sent: 0, told: [] }

  // fraktor-added: a connection that is open.
  pure val OPENED: State = { phase: Connected, pending: Nothing, inbox: [], isReading: true, sent: 0, told: [] }

  // Who talks to a connection. The commander sent `Connect`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:36-41
  type Party = Commander | Handler | Writer | Closer

  // Where a connection goes: to an address, to a name that the DNS cache has, or to a name that it has not.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:55-68
  type Remote = Address | Known | Unknown

  // What a read finds: a datagram, or that the peer has no socket.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:131-148
  type Arrival = Bytes(int) | NoPeer

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnected.scala:72-98
  type Ack = NoAck | Token(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnected.scala:88-95
  type Datagram = { bytes: int, ack: Ack, writer: Party }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:49-50
  type Pending = Nothing | Waiting(Datagram)

  // `Leaving`: the actor has stopped, and the host closes the socket.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:55-129
  type Phase = Unused | Resolving | Opening | Connected | Unregistering | Leaving

  // What the host does with a datagram: it takes it, has no room, or fails.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:150-167
  type Taking = Takes | HasNoRoom | Breaks

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnected.scala:137-168
  type Event =
    | Ready
    | Disconnected
    | Received(int)
    | Acked(int)
    | ConnectFailed
    | WriteFailed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:100
  type Notice = { to: Party, event: Event }

  // `inbox` has what the host has for the connection. `sent` counts the bytes that the host took. `told` has the
  // events of the last step.
  // fraktor-added: one record for what the users and the host can see.
  type State = {
    phase: Phase,
    pending: Pending,
    inbox: List[Arrival],
    isReading: bool,
    sent: int,
    told: List[Notice],
  }

  // fraktor-added: a batch while it reads.
  type Batch = { isDone: bool, left: List[Arrival], told: List[Notice] }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no connection is there.
  pure def vacant(told: List[Notice]): State =
    { phase: Unused, pending: Nothing, inbox: [], isReading: false, sent: 0, told: told }

  // fraktor-added: the bytes of a datagram that pass through the buffer.
  pure def carried(bytes: int): int = if (bytes < BUFFER) bytes else BUFFER

  // Whether the actor of the connection is there and takes the place.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:332-334
  pure def isAlive(s: State): bool = match s.phase {
    | Unused => false
    | Leaving => false
    | _ => true
  }

  // The actor stops, which closes the socket.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:169-176
  pure def left(s: State, told: List[Notice]): State =
    { ...s, phase: Leaving, pending: Nothing, inbox: [], isReading: false, told: told }

  // A command that finds the place taken fails. A name whose address is known fails at once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:55-92
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:367-386
  pure def withConnect(s: State, remote: Remote, hostOpens: bool): State =
    if (isAlive(s)) { ...s, told: REFUSED }
    else match remote {
      | Address => if (hostOpens) STARTED else vacant(REFUSED)
      | Known => vacant(REFUSED)
      | Unknown => { ...vacant([]), phase: Resolving }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:94-102
  pure def withConnected(s: State): State =
    { ...s, phase: Connected, isReading: true, told: [{ to: Commander, event: Ready }] }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:120-122
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:162
  pure def acknowledged(datagram: Datagram): List[Notice] = match datagram.ack {
    | NoAck => []
    | Token(token) => [{ to: datagram.writer, event: Acked(token) }]
  }

  // A connection that waits turns an empty datagram down too.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:116-126
  pure def withSend(s: State, datagram: Datagram): State =
    if (s.phase != Connected) { ...s, told: [] }
    else if (s.pending != Nothing) { ...s, told: [{ to: datagram.writer, event: WriteFailed }] }
    else if (datagram.bytes == 0) { ...s, told: acknowledged(datagram) }
    else { ...s, pending: Waiting(datagram), told: [] }

  // The host has room, and is asked once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:128
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:150-167
  pure def withWritable(s: State, taking: Taking): State = match s.pending {
    | Nothing => { ...s, told: [] }
    | Waiting(datagram) => match taking {
      | Takes => { ...s, pending: Nothing, sent: s.sent + carried(datagram.bytes), told: acknowledged(datagram) }
      | HasNoRoom => { ...s, pending: Nothing, told: [{ to: datagram.writer, event: WriteFailed }] }
      | Breaks => left(s, [])
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:131-148
  pure def withRead(batch: Batch, arrival: Arrival): Batch =
    if (batch.isDone) { ...batch, left: batch.left.append(arrival) }
    else match arrival {
      | NoPeer => { ...batch, isDone: true }
      | Bytes(bytes) =>
        if (bytes == 0) { ...batch, isDone: true }
        else { ...batch, told: batch.told.append({ to: Handler, event: Received(carried(bytes)) }) }
    }

  // A batch reads until a read gets no bytes. The connection reads again whatever it was told before.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:131-148
  pure def withBatch(s: State): State = {
    pure val batch = s.inbox.foldl({ isDone: false, left: [], told: [] }, (acc, arrival) => withRead(acc, arrival))
    { ...s, inbox: batch.left, isReading: true, told: batch.told }
  }

  // fraktor-added: what the host has for the next batch. New datagrams come when the old ones are read.
  pure def arrivalsFor(s: State): Set[List[Arrival]] = if (s.inbox.length() > 0) Set([]) else ARRIVALS

  // fraktor-added: whether the host was asked to say when it has room.
  pure def isWaiting(s: State): bool = s.pending != Nothing

  // fraktor-added: a datagram of the writer, which wants an acknowledgement.
  pure def datagramOf(bytes: int): Datagram = { bytes: bytes, ack: Token(1), writer: Writer }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnected.scala:172-182
  action init: bool = state' = vacant([])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnectedManager.scala:27-31
  action connect: bool = {
    nondet remote = Set(Address, Known, Unknown).oneOf()
    nondet hostOpens = Set(true, false).oneOf()
    all { state.phase == Unused or isAlive(state), state' = withConnect(state, remote, hostOpens) }
  }

  // The lookup ends with an answer or without one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:70-80
  action resolved: bool = {
    nondet isFound = Set(true, false).oneOf()
    all { state.phase == Resolving, state' = vacant(REFUSED) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:94-102
  action connected: bool = all { state.phase == Opening, state' = withConnected(state) }

  // An option fails after the registration of the socket.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:95-99
  action connectBreaks: bool = all { state.phase == Opening, state' = left(state, []) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:107
  action readable: bool = {
    nondet arrivals = arrivalsFor(state).oneOf()
    all {
      state.phase == Connected and state.isReading,
      state' = withBatch({ ...state, inbox: state.inbox.concat(arrivals) }),
    }
  }

  // The host fails at a read.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:139-147
  action readBreaks: bool = all {
    state.phase == Connected and state.isReading and state.inbox.length() == 0,
    state' = left(state, []),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:105
  action suspendReading: bool = all { state.phase == Connected, state' = { ...state, isReading: false, told: [] } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:106
  action resumeReading: bool = all { state.phase == Connected, state' = { ...state, isReading: true, told: [] } }

  // The host has said that there is something to read before it hears of the `SuspendReading`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:105-107
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:144-147
  action suspendTooLate: bool = {
    nondet arrivals = arrivalsFor(state).oneOf()
    all {
      state.phase == Connected and state.isReading,
      state' = withBatch({ ...state, inbox: state.inbox.concat(arrivals) }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:116-126
  action send: bool = {
    nondet bytes = Set(0, 1, 3).oneOf()
    nondet ack = Set(NoAck, Token(1)).oneOf()
    nondet writer = Set(Writer, Handler).oneOf()
    all { isAlive(state), state' = withSend(state, { bytes: bytes, ack: ack, writer: writer }) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:128
  action writable: bool = {
    nondet taking = Set(Takes, HasNoRoom, Breaks).oneOf()
    all { isWaiting(state), state' = withWritable(state, taking) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:109-114
  action disconnect: bool = all {
    state.phase == Connected,
    state' = { ...left(state, []), phase: Unregistering },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:52
  action handlerStops: bool = all {
    state.phase == Resolving or state.phase == Opening or state.phase == Connected,
    state' = if (state.phase == Resolving) vacant([]) else left(state, []),
  }

  // The host has closed the socket.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:109-114
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:169-176
  action closed: bool = all {
    state.phase == Unregistering or state.phase == Leaving,
    state' = vacant(if (state.phase == Unregistering) [{ to: Closer, event: Disconnected }] else []),
  }

  // fraktor-added: what starts a connection.
  action openingStep: bool = any { connect, resolved, connected }

  // fraktor-added: what a connection reads.
  action readingStep: bool = any { readable, suspendReading, resumeReading, suspendTooLate }

  // fraktor-added: what ends a connection.
  action endingStep: bool = any { connectBreaks, readBreaks, disconnect, handlerStops }

  // fraktor-added: next-state relation of the model. A walk takes each group equally often.
  action step: bool = any { openingStep, readingStep, endingStep, send, writable, closed }

  // fraktor-added: the steps of a connection that lives longer.
  action transferStep: bool = any { openingStep, readingStep, send, writable, closed }

  // fraktor-added: negative control, a connect to a name uses the answer of DNS.
  action mutantConnectToName: bool = all { state.phase == Unused, state' = STARTED }

  // fraktor-added: negative control, a datagram is written before the host has room.
  action mutantSendAtOnce: bool = all {
    state.phase == Connected and not(isWaiting(state)),
    state' = { ...state, sent: state.sent + 1, told: [{ to: Writer, event: Acked(1) }] },
  }

  // fraktor-added: negative control, a datagram has a second try.
  action mutantSecondTry: bool = all { isWaiting(state), state' = { ...state, told: [] } }

  // fraktor-added: negative control, a batch has the limit of a listener.
  action mutantLimitBatch: bool = all {
    state.phase == Connected and state.isReading and state.inbox.length() == 0,
    state' = {
      ...withBatch({ ...state, inbox: [Bytes(1), Bytes(1)] }),
      inbox: [Bytes(1)],
    },
  }

  // fraktor-added: negative control, an empty datagram is delivered.
  action mutantDeliverEmpty: bool = all {
    state.phase == Connected and state.isReading and state.inbox.length() == 0,
    state' = { ...state, told: [{ to: Handler, event: Received(0) }] },
  }

  // fraktor-added: negative control, a connection ends with the socket of its peer.
  action mutantEndWithPeer: bool = all {
    state.phase == Connected and state.isReading and state.inbox.length() == 0,
    state' = left(state, []),
  }

  // fraktor-added: negative control, the requester hears of the disconnect before the socket is closed.
  action mutantDisconnectedEarly: bool = all {
    state.phase == Connected,
    state' = { ...left(state, [{ to: Closer, event: Disconnected }]), phase: Unregistering },
  }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepConnectToName: bool = any { step, mutantConnectToName }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepSendAtOnce: bool = any { transferStep, mutantSendAtOnce }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepSecondTry: bool = any { transferStep, mutantSecondTry }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepLimitBatch: bool = any { transferStep, mutantLimitBatch }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepDeliverEmpty: bool = any { transferStep, mutantDeliverEmpty }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepEndWithPeer: bool = any { transferStep, mutantEndWithPeer }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepDisconnectedEarly: bool = any { transferStep, mutantDisconnectedEarly }

  // Only an open connection has a datagram that waits, and none waits without bytes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:116-126
  val pendingIsOpen: bool = match state.pending {
    | Nothing => true
    | Waiting(datagram) => state.phase == Connected and datagram.bytes > 0
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:104-107
  val onlyAnOpenConnectionReads: bool = and {
    state.isReading implies state.phase == Connected,
    state.inbox.length() > 0 implies state.phase == Connected,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:133
  val nothingEmptyIsDelivered: bool = state.told.foldl(true, (holds, notice) => match notice.event {
    | Received(bytes) => holds and bytes > 0
    | _ => holds
  })

  // fraktor-added: every rule of the contract.
  val invariant: bool = and { pendingIsOpen, onlyAnOpenConnectionReads, nothingEmptyIsDelivered }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/UdpConnectedIntegrationSpec.scala:61-68
  run unknownNameFailsTest = (state' = withConnect(vacant([]), Unknown, true))
    .expect(state.phase == Resolving and state.told == [] and invariant)
    .then(resolved).expect(state == vacant(REFUSED) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:57-60
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:88
  run knownNameFailsTooTest = (state' = withConnect(vacant([]), Known, true))
    .expect(state == vacant(REFUSED) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/UdpConnectedIntegrationSpec.scala:79-95
  run sendsAndReceivesTest = (state' = withConnect(vacant([]), Address, true))
    .then(connected).expect(state.told == [{ to: Commander, event: Ready }] and invariant)
    .then(state' = withSend(state, datagramOf(1))).expect(state.told == [] and isWaiting(state) and invariant)
    .then(state' = withWritable(state, Takes))
    .expect(state.told == [{ to: Writer, event: Acked(1) }] and state.sent == 1 and invariant)
    .then(state' = withBatch({ ...state, inbox: [Bytes(1)] }))
    .expect(state.told == [{ to: Handler, event: Received(1) }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/UdpConnectedIntegrationSpec.scala:138-174
  run survivesItsPeerTest = (state' = withBatch({ ...OPENED, inbox: [NoPeer] }))
    .expect(state.told == [] and state.isReading and state.phase == Connected and invariant)
    .then(state' = withSend(state, datagramOf(1)))
    .then(state' = withWritable(state, Takes)).expect(state.sent == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:150-167
  run oneTryTest = (state' = withSend(OPENED, datagramOf(1)))
    .then(state' = withSend(state, datagramOf(0)))
    .expect(state.told == [{ to: Writer, event: WriteFailed }] and isWaiting(state) and invariant)
    .then(state' = withWritable(state, HasNoRoom))
    .expect(state.told == [{ to: Writer, event: WriteFailed }] and not(isWaiting(state)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:131-148
  run batchHasNoLimitTest = (state' = withBatch({ ...OPENED, inbox: [Bytes(1), Bytes(3), Bytes(1), Bytes(0), Bytes(1)] }))
    .expect(and {
      state.told == [
        { to: Handler, event: Received(1) },
        { to: Handler, event: Received(2) },
        { to: Handler, event: Received(1) },
      ],
      state.inbox == [Bytes(1)],
      invariant,
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:109-114
  run disconnectWaitsForTheHostTest = (state' = OPENED)
    .then(disconnect).expect(state.told == [] and invariant)
    .then(closed).expect(state.told == [{ to: Closer, event: Disconnected }] and invariant)

  // fraktor-added: the replay shows the refusal.
  run mutantConnectToNameTest = init.then(mutantConnectToName).expect(state.phase == Opening)

  // fraktor-added: the replay shows that the datagram waits.
  run mutantSendAtOnceTest = (state' = OPENED).then(mutantSendAtOnce).expect(state.sent == 1)

  // fraktor-added: the replay shows the refusal.
  run mutantSecondTryTest = (state' = withSend(OPENED, datagramOf(1)))
    .then(mutantSecondTry).expect(isWaiting(state))

  // fraktor-added: the replay shows the third datagram.
  run mutantLimitBatchTest = (state' = OPENED).then(mutantLimitBatch).expect(state.inbox.length() == 1)

  // fraktor-added: the negative control breaks the invariant.
  run mutantDeliverEmptyTest = (state' = OPENED).then(mutantDeliverEmpty).expect(not(nothingEmptyIsDelivered))

  // fraktor-added: the replay shows that the connection stays.
  run mutantEndWithPeerTest = (state' = OPENED).then(mutantEndWithPeer).expect(state.phase == Leaving)

  // fraktor-added: the replay shows that nobody was told.
  run mutantDisconnectedEarlyTest = (state' = OPENED)
    .then(mutantDisconnectedEarly).expect(state.told.length() == 1)
}
