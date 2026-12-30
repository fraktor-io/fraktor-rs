// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the users of `IO(Udp)` see of a listener and of a simple sender.
//
// The model has one place for a socket, and one socket after the other in it. Every step is one message to an
// actor of the extension, or one answer of the host. A socket keeps at most one datagram that the host has not
// taken, and turns every other one down. The host is asked twice for a datagram at most. A name gets an address
// only from the DNS cache.
//
// A failure is told where Pekko tells one, and nowhere else. A listener whose socket cannot be made fails without
// a word, and so does an actor whose host fails at a read, at a write to an address, or at a second try.
//
// The host is a port, so it answers a bind and a close later, in a step of its own. The lookup that a name starts
// is outside this contract.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:34-131
// impl: actor/src/main/scala/org/apache/pekko/io/UdpSender.scala:31-90
// impl: actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala:30-116
// impl: actor/src/main/scala/org/apache/pekko/io/UdpManager.scala:59-71
// spec: actor-tests/src/test/scala/org/apache/pekko/io/UdpIntegrationSpec.scala:52-141
// Differences: the options of a user, below.
//
// CAUTION (2026-12-30, #3745): Pekko hands the socket to options that a user defines, and lets one of them make the
// channel. `no_std` has no socket type that all hosts share, so `Bind` and `SimpleSender` take the standard options
// alone, and the transport makes the socket and applies them. A failure of either ends the attempt as in Pekko
// (`bind`, `simpleSender`, `openBreaks`).
// Recorded in docs/pekko-differences/3745-io-user-defined-socket-option-hooks.yaml.
module udp_transfer_contract {
  // fraktor-added: the bytes of one buffer. What does not fit is lost.
  pure val BUFFER = 2

  // fraktor-added: the reads of one batch, which are one more than `receive-throughput` of the model.
  pure val READS = 2

  // fraktor-added: the datagrams that come before a batch, as their sizes.
  pure val ARRIVALS = Set([0], [1], [3], [1, 3], [3, 0, 1])

  // Who talks to a socket. The commander sent `Bind` or `SimpleSender`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:34-45
  type Party = Commander | Handler | Writer | Closer

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpManager.scala:62-70
  type Kind = Listener | Sender

  // Where a datagram goes: to an address, to a name whose address the DNS cache has, to a name that is cached
  // without an address, or to a name that is not cached.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala:55-81
  type Target = Address | Known | Unanswerable | Unknown

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:74-101
  type Ack = NoAck | Token(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:98-102
  type Datagram = { bytes: int, target: Target, ack: Ack, writer: Party }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala:33-38
  type Pending = Nothing | Trying(Datagram)

  // `Leaving`: the actor has stopped, and the host closes the socket.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:78-100
  type Phase = Unused | Opening | Ready | Unregistering | Leaving

  // What the host does with a request for a socket. `CannotCreate` is a failure of the creator.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:47-76
  type OpenAnswer = Opens | CannotCreate | Refuses

  // What the host does with a datagram: it takes it, has no room, or fails.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala:86-114
  type Taking = Takes | HasNoRoom | Breaks

  // A failed `Send` comes back with the target that it had then.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:156-192
  type Event =
    | Bound
    | SimpleSenderReady
    | Unbound
    | Received(int)
    | Acked(int)
    | BindFailed
    | SimpleSenderFailed
    | SendFailed(Target)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:106
  type Notice = { to: Party, event: Event }

  // `inbox` has the datagrams that the host has for the socket. `sent` counts the bytes that the host took. `told`
  // has the events of the last step.
  // fraktor-added: one record for what the users and the host can see.
  type State = {
    kind: Kind,
    phase: Phase,
    pending: Pending,
    inbox: List[int],
    isReading: bool,
    sent: int,
    told: List[Notice],
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no socket is there.
  pure def vacant(told: List[Notice]): State =
    { kind: Listener, phase: Unused, pending: Nothing, inbox: [], isReading: false, sent: 0, told: told }

  // fraktor-added: the host opens a socket.
  pure def started(kind: Kind): State = { ...vacant([]), kind: kind, phase: Opening }

  // fraktor-added: the bytes of a datagram that pass through the buffer.
  pure def carried(bytes: int): int = if (bytes < BUFFER) bytes else BUFFER

  // Whether the actor of the socket is there and takes the place.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:332-334
  pure def isAlive(s: State): bool = match s.phase {
    | Unused => false
    | Leaving => false
    | _ => true
  }

  // The actor stops, which closes the socket.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:123-131
  pure def left(s: State, told: List[Notice]): State =
    { ...s, phase: Leaving, pending: Nothing, inbox: [], isReading: false, told: told }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:78-82
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpSender.scala:73-81
  pure def withOpened(s: State): State = match s.kind {
    | Listener => { ...s, phase: Ready, isReading: true, told: [{ to: Commander, event: Bound }] }
    | Sender => { ...s, phase: Ready, told: [{ to: Commander, event: SimpleSenderReady }] }
  }

  // A command that finds the place taken fails. A listener whose socket cannot be made fails before it can answer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:45-76
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpSender.scala:43-71
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:367-386
  pure def withRequest(s: State, kind: Kind, answer: OpenAnswer): State = {
    pure val refused: List[Notice] = match kind {
      | Listener => [{ to: Commander, event: BindFailed }]
      | Sender => [{ to: Commander, event: SimpleSenderFailed }]
    }
    if (isAlive(s)) { ...s, told: refused }
    else match answer {
      | Opens => started(kind)
      | CannotCreate => vacant(if (kind == Listener) [] else refused)
      | Refuses => vacant(refused)
    }
  }

  // fraktor-added: a socket that is open.
  pure def opened(kind: Kind): State = withOpened(started(kind))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala:51-53
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala:105
  pure def acknowledged(datagram: Datagram): List[Notice] = match datagram.ack {
    | NoAck => []
    | Token(token) => [{ to: datagram.writer, event: Acked(token) }]
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala:47-49
  pure def refusal(datagram: Datagram): List[Notice] = [{ to: datagram.writer, event: SendFailed(datagram.target) }]

  // Asks the host to take a datagram. One without room waits for a second try, and that is the last one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala:86-114
  pure def attempted(s: State, datagram: Datagram, isRetry: bool, taking: Taking): State = match taking {
    | Takes => { ...s, pending: Nothing, sent: s.sent + carried(datagram.bytes), told: acknowledged(datagram) }
    | HasNoRoom =>
      if (isRetry) { ...s, pending: Nothing, told: refusal(datagram) }
      else { ...s, pending: Trying(datagram), told: [] }
    | Breaks => left(s, [])
  }

  // A socket that waits turns an empty datagram down too. A failure is an answer only for a name.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala:46-81
  pure def withSend(s: State, datagram: Datagram, taking: Taking): State =
    if (s.phase != Ready) { ...s, told: [] }
    else if (s.pending != Nothing) { ...s, told: refusal(datagram) }
    else if (datagram.bytes == 0) { ...s, told: acknowledged(datagram) }
    else match datagram.target {
      | Address => attempted(s, datagram, false, taking)
      | Known =>
        if (taking == Breaks) { ...s, told: refusal(datagram) }
        else attempted(s, { ...datagram, target: Address }, false, taking)
      | Unanswerable => { ...s, told: refusal(datagram) }
      | Unknown => { ...s, told: refusal(datagram) }
    }

  // The host has room again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala:83
  pure def withWritable(s: State, taking: Taking): State = match s.pending {
    | Nothing => { ...s, told: [] }
    | Trying(datagram) => attempted(s, datagram, true, taking)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:105-107
  pure def received(datagrams: List[int]): List[Notice] =
    datagrams.foldl([], (told, bytes) => told.append({ to: Handler, event: Received(carried(bytes)) }))

  // fraktor-added: how many datagrams one batch takes.
  pure def taken(inbox: List[int]): int = if (inbox.length() < READS) inbox.length() else READS

  // A batch takes what its reads get. The listener reads again whatever it was told before.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:102-121
  pure def withBatch(s: State): State = {
    ...s,
    inbox: s.inbox.slice(taken(s.inbox), s.inbox.length()),
    isReading: true,
    told: received(s.inbox.slice(0, taken(s.inbox))),
  }

  // fraktor-added: whether a listener is open.
  pure def isListening(s: State): bool = s.kind == Listener and s.phase == Ready

  // fraktor-added: whether datagrams come. New ones do when the old ones are read.
  pure def arrivalsFor(s: State): Set[List[int]] = if (s.inbox.length() > 0) Set([]) else ARRIVALS

  // fraktor-added: whether the host was asked to say when it has room.
  pure def isWaiting(s: State): bool = s.pending != Nothing

  // fraktor-added: a datagram of the writer, which wants an acknowledgement.
  pure def datagramOf(bytes: int, target: Target): Datagram =
    { bytes: bytes, target: target, ack: Token(1), writer: Writer }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:238-242
  action init: bool = state' = vacant([])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpManager.scala:62-65
  action bind: bool = {
    nondet answer = Set(Opens, CannotCreate, Refuses).oneOf()
    all { state.phase == Unused or isAlive(state), state' = withRequest(state, Listener, answer) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpManager.scala:67-70
  action simpleSender: bool = {
    nondet answer = Set(Opens, CannotCreate, Refuses).oneOf()
    all { state.phase == Unused or isAlive(state), state' = withRequest(state, Sender, answer) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:78-82
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpSender.scala:73-81
  action openEnds: bool = all { state.phase == Opening, state' = withOpened(state) }

  // An option fails after the registration of the socket.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:66-76
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpSender.scala:73-78
  action openBreaks: bool = all {
    state.phase == Opening,
    state' = left(state, match state.kind {
      | Listener => [{ to: Commander, event: BindFailed }]
      | Sender => []
    }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:87
  action readable: bool = {
    nondet arrivals = arrivalsFor(state).oneOf()
    all {
      isListening(state) and state.isReading,
      state' = withBatch({ ...state, inbox: state.inbox.concat(arrivals) }),
    }
  }

  // The host fails after it gave what it had.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:115-120
  action readBreaks: bool = {
    nondet arrivals = Set([], [1]).oneOf()
    all {
      isListening(state) and state.isReading and state.inbox.length() == 0,
      state' = left(state, received(arrivals)),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:85
  action suspendReading: bool = all {
    isListening(state),
    state' = { ...state, isReading: false, told: [] },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:86
  action resumeReading: bool = all {
    isListening(state),
    state' = { ...state, isReading: true, told: [] },
  }

  // The host has said that there is something to read before it hears of the `SuspendReading`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:85-87
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:117-120
  action suspendTooLate: bool = {
    nondet arrivals = arrivalsFor(state).oneOf()
    all {
      isListening(state) and state.isReading,
      state' = withBatch({ ...state, inbox: state.inbox.concat(arrivals) }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala:46-81
  action send: bool = {
    nondet bytes = Set(0, 1, 3).oneOf()
    nondet target = Set(Address, Known, Unanswerable, Unknown).oneOf()
    nondet ack = Set(NoAck, Token(1)).oneOf()
    nondet writer = Set(Writer, Handler).oneOf()
    nondet taking = Set(Takes, HasNoRoom, Breaks).oneOf()
    all {
      isAlive(state),
      state' = withSend(state, { bytes: bytes, target: target, ack: ack, writer: writer }, taking),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala:83
  action writable: bool = {
    nondet taking = Set(Takes, HasNoRoom, Breaks).oneOf()
    all { state.phase == Ready and isWaiting(state), state' = withWritable(state, taking) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:89-92
  action unbind: bool = all {
    isListening(state),
    state' = { ...left(state, []), phase: Unregistering },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:45
  action handlerStops: bool = all {
    state.kind == Listener and (state.phase == Opening or state.phase == Ready),
    state' = left(state, []),
  }

  // The host has closed the socket.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:95-100
  action closed: bool = all {
    state.phase == Unregistering or state.phase == Leaving,
    state' = vacant(if (state.phase == Unregistering) [{ to: Closer, event: Unbound }] else []),
  }

  // fraktor-added: what starts a socket.
  action openingStep: bool = any { bind, simpleSender, openEnds }

  // fraktor-added: what a listener reads.
  action readingStep: bool = any { readable, suspendReading, resumeReading, suspendTooLate }

  // fraktor-added: what ends a socket.
  action endingStep: bool = any { openBreaks, readBreaks, unbind, handlerStops }

  // fraktor-added: next-state relation of the model. A walk takes each group equally often.
  action step: bool = any { openingStep, readingStep, endingStep, send, writable, closed }

  // fraktor-added: the steps of a socket that lives longer.
  action transferStep: bool = any { openingStep, readingStep, send, writable, closed }

  // fraktor-added: negative control, a datagram without room is refused at the first try.
  action mutantForgetRetry: bool = all {
    state.phase == Ready and not(isWaiting(state)),
    state' = {
      ...state,
      told: [{ to: Writer, event: SendFailed(Address) }],
    },
  }

  // fraktor-added: negative control, a datagram has a third try.
  action mutantThirdTry: bool = all {
    state.phase == Ready and isWaiting(state),
    state' = { ...state, told: [] },
  }

  // fraktor-added: negative control, the commander hears that the socket cannot be made.
  action mutantTellOfCreator: bool = all {
    state.phase == Unused,
    state' = vacant([{ to: Commander, event: BindFailed }]),
  }

  // fraktor-added: negative control, the listener ends when the host fails to take a datagram to a name.
  action mutantNameFailureStops: bool = all {
    state.phase == Ready and not(isWaiting(state)),
    state' = left(state, []),
  }

  // fraktor-added: negative control, a batch has no limit.
  action mutantReadWithoutLimit: bool = all {
    isListening(state) and state.isReading and state.inbox.length() == 0,
    state' = { ...state, told: received([1, 1, 1]) },
  }

  // fraktor-added: negative control, a batch keeps the reading suspended.
  action mutantStaySuspended: bool = all {
    isListening(state) and state.isReading and state.inbox.length() == 0,
    state' = { ...state, isReading: false, told: received([1]) },
  }

  // fraktor-added: negative control, the requester hears of the unbind before the socket is closed.
  action mutantUnboundEarly: bool = all {
    isListening(state),
    state' = { ...left(state, [{ to: Closer, event: Unbound }]), phase: Unregistering },
  }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepForgetRetry: bool = any { transferStep, mutantForgetRetry }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepThirdTry: bool = any { transferStep, mutantThirdTry }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepTellOfCreator: bool = any { step, mutantTellOfCreator }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepNameFailureStops: bool = any { transferStep, mutantNameFailureStops }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepReadWithoutLimit: bool = any { transferStep, mutantReadWithoutLimit }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepStaySuspended: bool = any { transferStep, mutantStaySuspended }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepUnboundEarly: bool = any { transferStep, mutantUnboundEarly }

  // Only an open socket has a datagram that waits, and none waits for a name or without bytes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala:47-61
  val pendingIsOpen: bool = match state.pending {
    | Nothing => true
    | Trying(datagram) => state.phase == Ready and datagram.bytes > 0 and datagram.target == Address
  }

  // A simple sender does not read, and a listener reads only while it is open.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpSender.scala:55
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:84-93
  val onlyAListenerReads: bool = and {
    state.isReading implies isListening(state),
    state.inbox.length() > 0 implies isListening(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:102-113
  val batchIsLimited: bool = state.told.foldl(0, (count, notice) => match notice.event {
    | Received(_) => count + 1
    | _ => count
  }) <= READS

  // fraktor-added: every rule of the contract.
  val invariant: bool = and { pendingIsOpen, onlyAListenerReads, batchIsLimited }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/UdpIntegrationSpec.scala:54-61
  run sendsWithoutBindingTest = (state' = started(Sender))
    .then(openEnds).expect(state.told == [{ to: Commander, event: SimpleSenderReady }] and invariant)
    .then(state' = withSend(state, datagramOf(1, Address), Takes))
    .expect(state.told == [{ to: Writer, event: Acked(1) }] and state.sent == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/UdpIntegrationSpec.scala:63-74
  run sendsAfterAFailedResolutionTest = (state' = withSend(opened(Sender), datagramOf(1, Unknown), Takes))
    .expect(state.told == [{ to: Writer, event: SendFailed(Unknown) }] and state.sent == 0 and invariant)
    .then(state' = withSend(state, datagramOf(1, Address), Takes)).expect(state.sent == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/UdpIntegrationSpec.scala:76-107
  run sendsBackAndForthTest = (state' = started(Listener))
    .then(openEnds).expect(state.told == [{ to: Commander, event: Bound }] and invariant)
    .then(state' = withBatch({ ...state, inbox: [1] }))
    .expect(state.told == [{ to: Handler, event: Received(1) }] and invariant)
    .then(state' = withSend(state, datagramOf(1, Address), Takes)).expect(state.sent == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/UdpIntegrationSpec.scala:133-140
  run failingOptionOfASenderTest = (state' = withRequest(vacant([]), Sender, Refuses))
    .expect(state.told == [{ to: Commander, event: SimpleSenderFailed }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:47-54
  run listenerWithoutASocketIsSilentTest = (state' = withRequest(vacant([]), Listener, CannotCreate))
    .expect(state == vacant([]) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala:95-103
  run secondTryIsTheLastTest = (state' = withSend(opened(Sender), datagramOf(1, Known), HasNoRoom))
    .expect(state.told == [] and isWaiting(state) and invariant)
    .then(state' = withWritable(state, HasNoRoom))
    .expect(state.told == [{ to: Writer, event: SendFailed(Address) }] and not(isWaiting(state)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala:47-53
  run waitingSocketRefusesTest = (state' = withSend(opened(Sender), datagramOf(1, Address), HasNoRoom))
    .then(state' = withSend(state, datagramOf(0, Address), Takes))
    .expect(state.told == [{ to: Writer, event: SendFailed(Address) }] and invariant)
    .then(state' = withWritable(state, Takes))
    .then(state' = withSend(state, datagramOf(0, Unknown), Takes))
    .expect(state.told == [{ to: Writer, event: Acked(1) }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala:60-81
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala:83
  run onlyANameSurvivesTheHostTest = (state' = withSend(opened(Sender), datagramOf(1, Known), Breaks))
    .expect(state.told == [{ to: Writer, event: SendFailed(Known) }] and state.phase == Ready and invariant)
    .then(state' = withSend(state, datagramOf(1, Known), HasNoRoom))
    .then(state' = withWritable(state, Breaks))
    .expect(state.told == [] and state.phase == Leaving and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:102-121
  run batchIsLimitedTest = (state' = withBatch({ ...opened(Listener), inbox: [3, 0, 1] }))
    .expect(and {
      state.told == [{ to: Handler, event: Received(2) }, { to: Handler, event: Received(0) }],
      state.inbox == [1],
      invariant,
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:84-100
  run unbindWaitsForTheHostTest = (state' = opened(Listener))
    .then(unbind).expect(state.told == [] and invariant)
    .then(closed).expect(state.told == [{ to: Closer, event: Unbound }] and invariant)

  // fraktor-added: the replay shows that the datagram waits.
  run mutantForgetRetryTest = (state' = opened(Sender))
    .then(mutantForgetRetry).expect(state.told.length() == 1 and not(isWaiting(state)))

  // fraktor-added: the replay shows the refusal.
  run mutantThirdTryTest = (state' = withSend(opened(Sender), datagramOf(1, Address), HasNoRoom))
    .then(mutantThirdTry).expect(isWaiting(state))

  // fraktor-added: the replay shows that nobody was told.
  run mutantTellOfCreatorTest = init.then(mutantTellOfCreator).expect(state.told.length() == 1)

  // fraktor-added: the replay shows the refusal and the open socket.
  run mutantNameFailureStopsTest = (state' = opened(Sender))
    .then(mutantNameFailureStops).expect(state.phase == Leaving)

  // fraktor-added: the negative control breaks the invariant.
  run mutantReadWithoutLimitTest = (state' = opened(Listener))
    .then(mutantReadWithoutLimit).expect(not(batchIsLimited))

  // fraktor-added: the replay shows that the listener reads.
  run mutantStaySuspendedTest = (state' = opened(Listener))
    .then(mutantStaySuspended).expect(not(state.isReading))

  // fraktor-added: the replay shows that nobody was told.
  run mutantUnboundEarlyTest = (state' = opened(Listener))
    .then(mutantUnboundEarly).expect(state.told.length() == 1)
}
