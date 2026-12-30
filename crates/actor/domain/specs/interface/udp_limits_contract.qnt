// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The settings that `pekko.io.udp` and `pekko.io.udp-connected` accept, how
// many datagrams one batch reads, and how much of a datagram a buffer carries.
// A listener reads once more than `receive-throughput` says. A connection
// reads until nothing is there. No code reads `select-timeout`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:39-54
// impl: actor/src/main/scala/org/apache/pekko/io/Udp.scala:212-254
// impl: actor/src/main/scala/org/apache/pekko/io/UdpConnected.scala:174-189
// impl: actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:38-39
// impl: actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:102-121
// impl: actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:131-167
// impl: actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala:86-93
// impl: actor/src/main/scala/org/apache/pekko/util/ByteString.scala:445-456
// impl: actor/src/main/resources/reference.conf:1080-1190
// spec: actor-tests/src/test/scala/org/apache/pekko/io/UdpIntegrationSpec.scala:76-107
// spec: actor-tests/src/test/scala/org/apache/pekko/io/UdpConnectedIntegrationSpec.scala:79-95
// Differences: none.
module udp_limits_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:226
  pure val INT_MAX = 2147483647

  // fraktor-added: bound of the datagrams that one batch gets in the model.
  pure val MAX_DATAGRAMS = 6

  // fraktor-added: lengths around the smallest, the default and the largest buffer.
  pure val LENGTHS = Set(0, 1, 2, 131071, 131072, 131073, INT_MAX - 1, INT_MAX)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:1080-1190
  pure val REFERENCE: Config = {
    maxChannels: AtMost(4096), associationRetries: 10, nrOfSelectors: 1,
    directBufferSize: 131072, directBufferPoolLimit: 1000, receiveThroughput: 3,
  }

  // fraktor-added: values on both sides of each limit.
  pure val CHANGES: Set[Change] = Set(
    SetMaxChannels(Unlimited), SetMaxChannels(AtMost(-1)), SetMaxChannels(AtMost(0)), SetMaxChannels(AtMost(1)),
    SetMaxChannels(AtMost(7)), SetMaxChannels(AtMost(INT_MAX)),
    SetAssociationRetries(-1), SetAssociationRetries(0), SetAssociationRetries(INT_MAX),
    SetNrOfSelectors(-1), SetNrOfSelectors(0), SetNrOfSelectors(1), SetNrOfSelectors(2), SetNrOfSelectors(INT_MAX),
    SetDirectBufferSize(0), SetDirectBufferSize(1), SetDirectBufferSize(INT_MAX - 1), SetDirectBufferSize(INT_MAX),
    SetDirectBufferSize(4294967296),
    SetDirectBufferPoolLimit(-1), SetDirectBufferPoolLimit(0), SetDirectBufferPoolLimit(INT_MAX),
    SetReceiveThroughput(-1), SetReceiveThroughput(0), SetReceiveThroughput(1), SetReceiveThroughput(2),
    SetReceiveThroughput(INT_MAX),
  )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:42-45
  type Channels = Unlimited | AtMost(int)

  // The numbers as the configuration gives them, before a check.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:42-47
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:215-218
  type Config = {
    maxChannels: Channels, associationRetries: int, nrOfSelectors: int,
    directBufferSize: int, directBufferPoolLimit: int, receiveThroughput: int,
  }

  // The settings that have a range, in the order in which Pekko reads them.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:42-47
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:215-216
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:39
  type Setting = MaxChannels | AssociationRetries | NrOfSelectors | DirectBufferSize | DirectBufferPoolLimit

  // A configuration that is accepted has the number of channels of one selector.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:215-228
  type Verdict = Refused(Setting) | Accepted(Channels)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:102
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:131
  type Socket = Listener | Connection

  // A batch ends because its count is used up, or because nothing is there.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:103-113
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:132-138
  type Batch = Idle | Reading({ socket: Socket, readsLeft: int }) | UsedUp(Socket) | Drained(Socket)

  // fraktor-added: one change of one setting.
  type Change = SetMaxChannels(Channels) | SetAssociationRetries(int) | SetNrOfSelectors(int)
    | SetDirectBufferSize(int) | SetDirectBufferPoolLimit(int) | SetReceiveThroughput(int)

  // fraktor-added: the settings, the batch, and the last datagram with what a buffer took of it.
  type State = { config: Config, verdict: Verdict, batch: Batch, received: int, datagram: int, carried: int }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the greater of two numbers.
  pure def greater(a: int, b: int): int = if (a > b) a else b

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:42-47
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:215
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:224-228
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/DirectByteBufferPool.scala:39
  pure def inRange(c: Config, setting: Setting): bool = match setting {
    | MaxChannels => match c.maxChannels {
        | Unlimited => true
        | AtMost(channels) => channels > 0
      }
    | AssociationRetries => c.associationRetries >= 0
    | NrOfSelectors => c.nrOfSelectors > 0
    | DirectBufferSize => c.directBufferSize < INT_MAX
    | DirectBufferPoolLimit => c.directBufferPoolLimit >= 0
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:222
  pure def channelsPerSelector(c: Config): Channels = match c.maxChannels {
    | Unlimited => Unlimited
    | AtMost(channels) => AtMost(greater(channels / c.nrOfSelectors, 1))
  }

  // The base class reads its settings first, and the pool is made last.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:42-47
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:212-228
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:236
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:252-253
  pure def checked(c: Config): Verdict =
    if (not(inRange(c, MaxChannels))) Refused(MaxChannels)
    else if (not(inRange(c, AssociationRetries))) Refused(AssociationRetries)
    else if (not(inRange(c, NrOfSelectors))) Refused(NrOfSelectors)
    else if (not(inRange(c, DirectBufferSize))) Refused(DirectBufferSize)
    else if (not(inRange(c, DirectBufferPoolLimit))) Refused(DirectBufferPoolLimit)
    else Accepted(channelsPerSelector(c))

  // After a datagram, a listener reads again while its count lasts. A connection
  // counts down too, and never looks at the count.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:108
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:133-136
  pure def afterDatagram(socket: Socket, readsLeft: int): Batch = match socket {
    | Listener => if (readsLeft > 0) Reading({ socket: Listener, readsLeft: readsLeft - 1 }) else UsedUp(Listener)
    | Connection => Reading({ socket: Connection, readsLeft: readsLeft - 1 })
  }

  // A buffer has room for `direct-buffer-size` bytes, and the rest of the datagram is lost.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:451-456
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala:89-92
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:154-157
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:104
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:133
  pure def carriedBytes(buffer: int, bytes: int): int = if (bytes < buffer) bytes else buffer

  // fraktor-added: the settings of a new extension, with no batch and no datagram yet.
  pure def loaded(c: Config): State =
    { config: c, verdict: checked(c), batch: Idle, received: 0, datagram: 0, carried: 0 }

  // fraktor-added: a configuration with one setting changed.
  pure def changed(c: Config, change: Change): Config = match change {
    | SetMaxChannels(channels) => { ...c, maxChannels: channels }
    | SetAssociationRetries(n) => { ...c, associationRetries: n }
    | SetNrOfSelectors(n) => { ...c, nrOfSelectors: n }
    | SetDirectBufferSize(n) => { ...c, directBufferSize: n }
    | SetDirectBufferPoolLimit(n) => { ...c, directBufferPoolLimit: n }
    | SetReceiveThroughput(n) => { ...c, receiveThroughput: n }
  }

  // fraktor-added: whether an extension could be made.
  pure def isAccepted(s: State): bool = match s.verdict {
    | Accepted(_) => true
    | Refused(_) => false
  }

  // fraktor-added: whether the batch is about to read.
  pure def isReading(s: State): bool = match s.batch {
    | Reading(_) => true
    | _ => false
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:116
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:140
  pure def begun(s: State, socket: Socket): State =
    { ...s, batch: Reading({ socket: socket, readsLeft: s.config.receiveThroughput }), received: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:105-108
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:133-136
  pure def withDatagram(s: State): State = match s.batch {
    | Reading(b) => { ...s, batch: afterDatagram(b.socket, b.readsLeft), received: s.received + 1 }
    | _ => s
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:1080-1190
  action init: bool = state' = loaded(REFERENCE)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:236
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnected.scala:174
  action configure: bool = {
    nondet change = CHANGES.oneOf()
    state' = loaded(changed(state.config, change))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:87
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:115-116
  action startListener: bool = all { isAccepted(state), not(isReading(state)), state' = begun(state, Listener) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:107
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:139-140
  action startConnection: bool = all { isAccepted(state), not(isReading(state)), state' = begun(state, Connection) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:105-108
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:133-136
  action readDatagram: bool = all {
    isReading(state),
    state.received < MAX_DATAGRAMS,
    state' = withDatagram(state),
  }

  // An empty datagram ends a batch of a connection too.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:109
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:133
  action readNothing: bool = match state.batch {
    | Reading(b) => state' = { ...state, batch: Drained(b.socket) }
    | _ => all { false, state' = state }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/WithUdpSend.scala:89-92
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:104-107
  action carry: bool = all {
    isAccepted(state),
    nondet bytes = LENGTHS.oneOf()
    state' = { ...state, datagram: bytes, carried: carriedBytes(state.config.directBufferSize, bytes) },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { configure, startListener, startConnection, readDatagram, readNothing, carry }

  // fraktor-added: batches with few changes of the settings, so that a walk reaches their ends.
  action batchStep: bool = any { startListener, startConnection, readDatagram, readNothing }

  // fraktor-added: negative control, a buffer of the size that `Int` just holds.
  action mutantAcceptLargestInt: bool =
    state' = { ...loaded({ ...REFERENCE, directBufferSize: INT_MAX }), verdict: Accepted(AtMost(4096)) }

  // fraktor-added: negative control, more selectors than channels leave a selector without a place.
  action mutantShareNothing: bool =
    state' = { ...loaded({ ...REFERENCE, nrOfSelectors: INT_MAX }), verdict: Accepted(AtMost(0)) }

  // fraktor-added: negative control, a datagram that is longer than the buffer goes out whole.
  action mutantCarryWhole: bool = state' = { ...state, datagram: 131073, carried: 131073 }

  // fraktor-added: a listener that takes `receive-throughput` for all of its reads.
  action stopEarly: bool = match state.batch {
    | Reading(b) => state' =
        if (b.readsLeft > 1) withDatagram(state)
        else { ...state, batch: UsedUp(b.socket), received: state.received + 1 }
    | _ => all { false, state' = state }
  }

  // fraktor-added: negative control, the comment of `reference.conf` in place of the code.
  action mutantStepListenerStopsEarly: bool = any { startListener, stopEarly }

  // fraktor-added: a connection that looks at its count.
  action stopByCount: bool = match state.batch {
    | Reading(b) => state' =
        { ...state, batch: if (b.readsLeft > 0) afterDatagram(b.socket, b.readsLeft) else UsedUp(b.socket),
          received: state.received + 1 }
    | _ => all { false, state' = state }
  }

  // fraktor-added: negative control, a connection with the limit of a listener.
  action mutantStepConnectionStops: bool = any { startConnection, stopByCount }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:42-47
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:215-228
  val acceptedIsInRange: bool = match state.verdict {
    | Accepted(_) => and {
        state.config.associationRetries >= 0,
        state.config.nrOfSelectors >= 1,
        state.config.directBufferSize <= INT_MAX - 1,
        state.config.directBufferPoolLimit >= 0,
      }
    | Refused(setting) => not(inRange(state.config, setting))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:222
  val everySelectorHasAPlace: bool = match state.verdict {
    | Refused(_) => true
    | Accepted(share) => match share {
        | Unlimited => state.config.maxChannels == Unlimited
        | AtMost(places) => match state.config.maxChannels {
            | Unlimited => false
            | AtMost(channels) => 1 <= places and places <= channels
          }
      }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:103-108
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:132-138
  val batchIsBounded: bool = match state.batch {
    | Idle => state.received == 0
    | Reading(b) => b.socket == Listener implies state.received <= greater(state.config.receiveThroughput, 0)
    | UsedUp(socket) =>
        socket == Listener and state.received == greater(state.config.receiveThroughput, 0) + 1
    | Drained(socket) => socket == Listener implies state.received <= greater(state.config.receiveThroughput, 0)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ByteString.scala:451-456
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:104
  val datagramFitsBuffer: bool = and {
    state.carried <= state.datagram,
    state.datagram > 0 implies state.carried <= state.config.directBufferSize,
    state.datagram > 0 and state.carried < state.datagram implies state.carried == state.config.directBufferSize,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:212-228
  val invariant: bool = and { acceptedIsInRange, everySelectorHasAPlace, batchIsBounded, datagramFitsBuffer }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:212-228
  run firstBadSettingTest = init.expect(state.verdict == Accepted(AtMost(4096)) and invariant)
    .then(all { state' = loaded({ ...REFERENCE, directBufferPoolLimit: -1, nrOfSelectors: 0 }) })
    .expect(state.verdict == Refused(NrOfSelectors) and invariant)
    .then(all { state' = loaded({ ...state.config, associationRetries: -1 }) })
    .expect(state.verdict == Refused(AssociationRetries) and invariant)
    .then(all { state' = loaded({ ...state.config, maxChannels: AtMost(0) }) })
    .expect(state.verdict == Refused(MaxChannels) and invariant)
    .then(all { state' = loaded({ ...REFERENCE, directBufferPoolLimit: -1 }) })
    .expect(state.verdict == Refused(DirectBufferPoolLimit) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:216
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:224-228
  run bufferSizeTest = init
    .then(all { state' = loaded({ ...REFERENCE, directBufferSize: INT_MAX - 1 }) })
    .expect(isAccepted(state) and invariant)
    .then(all { state' = loaded({ ...REFERENCE, directBufferSize: INT_MAX }) })
    .expect(state.verdict == Refused(DirectBufferSize) and invariant)
    .then(all { state' = loaded({ ...REFERENCE, directBufferSize: 0 }) })
    .expect(isAccepted(state) and carriedBytes(0, 5) == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Udp.scala:222
  run channelsPerSelectorTest = init
    .then(all { state' = loaded({ ...REFERENCE, maxChannels: AtMost(7), nrOfSelectors: 2 }) })
    .expect(state.verdict == Accepted(AtMost(3)) and invariant)
    .then(all { state' = loaded({ ...REFERENCE, maxChannels: AtMost(7), nrOfSelectors: 8 }) })
    .expect(state.verdict == Accepted(AtMost(1)) and invariant)
    .then(all { state' = loaded({ ...REFERENCE, maxChannels: Unlimited, nrOfSelectors: 8 }) })
    .expect(state.verdict == Accepted(Unlimited) and invariant)

  // The first read is outside the count, also when the count is 0.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpListener.scala:103-116
  run listenerReadsOnceMoreTest = init.then(startListener)
    .then(3.reps(_ => readDatagram)).expect(isReading(state) and invariant)
    .then(readDatagram).expect(state.batch == UsedUp(Listener) and state.received == 4 and invariant)
    .then(all { state' = loaded({ ...REFERENCE, receiveThroughput: 0 }) }).then(startListener)
    .then(readDatagram).expect(state.batch == UsedUp(Listener) and state.received == 1 and invariant)
    .then(all { state' = loaded({ ...REFERENCE, receiveThroughput: -1 }) }).then(startListener)
    .then(readDatagram).expect(state.batch == UsedUp(Listener) and state.received == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/UdpConnection.scala:132-140
  run connectionReadsUntilNothingTest = init
    .then(all { state' = loaded({ ...REFERENCE, receiveThroughput: 0 }) }).then(startConnection)
    .then(5.reps(_ => readDatagram)).expect(isReading(state) and invariant)
    .then(readNothing).expect(state.batch == Drained(Connection) and state.received == 5 and invariant)

  // fraktor-added: each negative control breaks the invariant.
  run mutantsBreakTheRulesTest = init.then(mutantAcceptLargestInt).expect(not(acceptedIsInRange))
    .then(init).then(mutantShareNothing).expect(not(everySelectorHasAPlace))
    .then(init).then(mutantCarryWhole).expect(not(datagramFitsBuffer))
    .then(init).then(startListener).then(3.reps(_ => stopEarly)).expect(not(batchIsBounded))
    .then(init).then(startConnection).then(4.reps(_ => stopByCount)).expect(not(batchIsBounded))
}
