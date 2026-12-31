// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the users of `IO(Tcp)` see of a listener and of its connections when they ask for each part of the work.
//
// `Bind` and `Connect` have a pull mode. A listener in pull mode accepts as many connections as the last
// `ResumeAccepting` said, and a connection in pull mode hands on one part of the bytes for each `ResumeReading`.
// In push mode a listener accepts everything, and a connection reads until somebody suspends it.
//
// The selector tells of a socket that is ready for as long as the interest in it lasts, so a step goes on until
// nothing is left that the actors asked for. A message can also overtake the notice of the selector. The actions
// that have `While` in their names are that order: the message first, and the notice after it.
//
// A listener in push mode accepts in turns, one for each notice. A `ResumeAccepting` that is not positive governs the
// next turn alone: that turn accepts nothing, and the connection waits for the turn after it. The model stops between
// the two turns. The actions that have `BetweenTurns` in their names are a command that comes behind the notice of
// the first turn, and before the second turn. Nothing else happens until the second turn is over.
//
// The first connection that is accepted is the one that reads. `tcp_connection_contract` has the writes, the ends
// and the failures. The size of an accept turn, `batch-accept-limit`, is not visible in these steps.
//
// A rule that needs the state after another rule gives that state a name first. Apalache copies the argument of a
// call to every place that uses it, so calls within calls grew to 43 million nodes here before the search began.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:64-152
// impl: actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:53-116
// impl: actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:249-307
// impl: actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:161-197
// spec: actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala:49-144
// spec: actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:363-425
// Differences: none
module tcp_pull_mode_contract {
  // fraktor-added: the bytes of one buffer. `direct-buffer-size` of the model.
  pure val BUFFER = 2

  // fraktor-added: the most connections that wait, and the most bytes that wait.
  pure val BACKLOG = 3

  // Where the connection that reads is. `Absent`: nothing was accepted. `Unregistered`: it waits for its handler.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:74-116
  type Phase = Absent | Unregistered | Registered | Ended

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Tcp.scala:451-605
  type Event = Connected | Received(int) | PeerClosed | Unbound

  // `credit` is `acceptLimit` in pull mode, and 0 in push mode. `waiting` counts the connections that nobody
  // accepted. `isSkipping`: in push mode, `acceptLimit` is not positive, so the next turn accepts nothing.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:64
  type Listener = { isListening: bool, credit: int, waiting: int, isSkipping: bool }

  // `isReading` is the interest in `OP_READ`. `inbox` counts the bytes that the peer sent and nobody read.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:53
  type Reader = { phase: Phase, isSuspended: bool, isReading: bool, inbox: int, isPeerDone: bool }

  // `limit` has the places for connections. `started` counts the connections that have an actor, and `dropped` the
  // ones that were closed without one.
  // `told` has the events of the last step.
  // fraktor-added: one record for what the users and the host can see.
  type State = {
    isPull: bool,
    limit: int,
    listener: Listener,
    started: int,
    dropped: int,
    reader: Reader,
    told: List[Event],
  }

  // fraktor-added: the one state variable.
  var state: State

  // A listener that is bound, and has no connection yet.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:64
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:53
  pure def bound(isPull: bool, limit: int): State = {
    isPull: isPull,
    limit: limit,
    listener: { isListening: true, credit: 0, waiting: 0, isSkipping: false },
    started: 0,
    dropped: 0,
    reader: { phase: Absent, isSuspended: isPull, isReading: false, inbox: 0, isPeerDone: false },
    told: [],
  }

  // fraktor-added: the smaller number.
  pure def smaller(a: int, b: int): int = if (a < b) a else b

  // fraktor-added: the larger number.
  pure def larger(a: int, b: int): int = if (a < b) b else a

  // fraktor-added: one event for each connection that has found a place. A listener has two places at most.
  pure def connections(placed: int): List[Event] =
    if (placed > 1) [Connected, Connected] else if (placed == 1) [Connected] else []

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:369
  pure def free(s: State): int = s.limit - s.started + (if (s.reader.phase == Ended) 1 else 0)

  // Whether the listener has asked the selector for a connection that it would accept.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:104-111
  pure def isAccepting(s: State): bool = s.listener.isListening and (s.isPull implies s.listener.credit > 0)

  // Whether a push listener has had a turn that accepted nothing, and its next turn has not come.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:105-107
  pure def isBetweenTurns(s: State): bool = not(s.isPull) and s.listener.waiting > 0

  // Accepts what waits, as far as the credit goes. A connection that finds no place is dropped, and has used its
  // credit all the same.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:104-118
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:135-152
  pure def accepting(s: State): State = {
    pure val listener = s.listener
    pure val taken = if (s.isPull) smaller(listener.credit, listener.waiting) else listener.waiting
    pure val placed = smaller(taken, free(s))
    pure val isFirst = s.reader.phase == Absent and placed > 0
    {
      ...s,
      listener: {
        ...listener,
        credit: if (s.isPull) listener.credit - taken else 0,
        waiting: listener.waiting - taken,
      },
      started: s.started + placed,
      dropped: s.dropped + taken - placed,
      reader: if (isFirst) { ...s.reader, phase: Unregistered } else s.reader,
      told: connections(placed),
    }
  }

  // One turn for what waits. A push listener whose limit is not positive accepts nothing, and has the whole
  // `batch-accept-limit` for the next turn.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:105-107
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:135-152
  pure def turned(s: State): State =
    if (s.listener.isSkipping) { ...s, listener: { ...s.listener, isSkipping: false }, told: [] } else accepting(s)

  // The number takes the place of the one that is left. In push mode it governs the next turn alone.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:109-111
  pure def withCredit(s: State, batchSize: int): State = {
    ...s,
    listener: {
      ...s.listener,
      credit: if (s.isPull) larger(batchSize, 0) else 0,
      isSkipping: not(s.isPull) and batchSize <= 0,
    },
    told: [],
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala:90
  pure def withArrival(s: State): State = { ...s, listener: { ...s.listener, waiting: s.listener.waiting + 1 } }

  // The connections that nobody accepted end with the listening socket.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:120-133
  pure def unbound(s: State): State = {
    ...s,
    listener: { isListening: false, credit: 0, waiting: 0, isSkipping: false },
    dropped: s.dropped + s.listener.waiting,
    told: [Unbound],
  }

  // One read in pull mode: a part of the bytes, or the end, or nothing. Only when nothing is there does the
  // connection ask the selector.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:265-307
  pure def pulled(s: State): State = {
    pure val reader = s.reader
    pure val bytes = smaller(BUFFER, reader.inbox)
    if (bytes > 0)
      { ...s, reader: { ...reader, inbox: reader.inbox - bytes }, told: s.told.append(Received(bytes)) }
    else if (reader.isPeerDone)
      { ...s, reader: { ...reader, phase: Ended, isReading: false }, told: s.told.append(PeerClosed) }
    else { ...s, reader: { ...reader, isReading: true } }
  }

  // fraktor-added: the next part of the bytes, if one is there.
  pure def pulledIfAny(s: State): State = if (s.reader.inbox > 0) pulled(s) else s

  // Reads in push mode until nothing is there, and then waits for more or ends. Two buffers hold all that can wait.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:265-307
  pure def drained(s: State): State = {
    pure val once = pulledIfAny(s)
    pulledIfAny(once)
  }

  // One turn of a connection that is registered. A connection that is suspended does not read.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:263-264
  pure def reading(s: State): State =
    if (s.reader.phase != Registered or s.reader.isSuspended) s
    else if (s.isPull) pulled(s)
    else {
      pure val empty = drained(s)
      pulled(empty)
    }

  // Whether something is there to read, or the end of it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:161-197
  pure def isReadable(s: State): bool = s.reader.inbox > 0 or s.reader.isPeerDone

  // The selector takes the interest away before it tells the connection.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:161-197
  pure def notified(s: State): State = {
    pure val unasked = { ...s, reader: { ...s.reader, isReading: false } }
    if (s.reader.isReading and isReadable(s)) reading(unasked) else s
  }

  // What the peer does reaches the connection only when it has asked for it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:114
  pure def withBytes(s: State, bytes: int): State =
    { ...s, reader: { ...s.reader, inbox: s.reader.inbox + bytes } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:90-94
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:253-256
  pure def resumed(s: State): State = {
    pure val open = { ...s, reader: { ...s.reader, isSuspended: false }, told: [] }
    pure val read = reading(open)
    notified(read)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:96-97
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:249-252
  pure def suspended(s: State): State =
    { ...s, reader: { ...s.reader, isSuspended: true, isReading: false }, told: [] }

  // A connection in push mode begins to read, whatever it heard before.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:75-91
  pure def registered(s: State): State = {
    pure val open = { ...s, reader: { ...s.reader, phase: Registered }, told: [] }
    if (s.isPull and s.reader.isSuspended) open else resumed(open)
  }

  // The connection has the bytes and the command, and the notice of the selector comes last.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:113-114
  pure def resumedWhileReady(s: State, bytes: int): State = {
    pure val ready = withBytes({ ...s, reader: { ...s.reader, isReading: false } }, bytes)
    pure val commanded = resumed(ready)
    pure val read = reading(commanded)
    notified(read)
  }

  // fraktor-added: whether the connection is there.
  pure def isAlive(s: State): bool = s.reader.phase == Unregistered or s.reader.phase == Registered

  // fraktor-added: whether the peer can still send this many bytes in the model.
  pure def canSend(s: State, bytes: int): bool = and {
    isAlive(s),
    not(s.reader.isPeerDone),
    s.reader.inbox + bytes <= BACKLOG,
  }

  // fraktor-added: whether nothing has arrived. A negative control that begins here looks the same in every walk.
  pure def isFresh(s: State): bool = s.started + s.dropped + s.listener.waiting == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:64
  action init: bool = {
    nondet isPull = Set(true, false).oneOf()
    nondet limit = 1.to(2).oneOf()
    state' = bound(isPull, limit)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:105-107
  action arrive: bool = {
    val arrived = withArrival(state)
    all { state.listener.isListening, state.listener.waiting < BACKLOG, state' = turned(arrived) }
  }

  // The selector tells of the connection that the turn before did not accept.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:105-107
  action nextTurn: bool = all { isBetweenTurns(state), state' = turned(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:109-111
  action resumeAccepting: bool = {
    nondet batchSize = Set(-1, 0, 1, 2, 3).oneOf()
    val replaced = withCredit(state, batchSize)
    all { state.listener.isListening, state' = accepting(replaced) }
  }

  // The selector finds a connection while the command is on its way, and the listener hears of it later.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:104-111
  action resumeAcceptingWhileArriving: bool = {
    nondet batchSize = Set(-1, 0, 1, 2, 3).oneOf()
    val replaced = withCredit(state, batchSize)
    val arrived = withArrival(replaced)
    all { isAccepting(state), state' = turned(arrived) }
  }

  // The command comes behind the notice of a turn that accepts nothing, and governs the turn after it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:105-111
  action resumeAcceptingBetweenTurns: bool = {
    nondet batchSize = Set(-1, 0, 1, 2, 3).oneOf()
    val arrived = withArrival(state)
    val skipped = turned(arrived)
    all { state.listener.isSkipping, state' = withCredit(skipped, batchSize) }
  }

  // An accept that fails uses no credit, and the listener asks again. It ends the turn in push mode.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:135-152
  action acceptBreaks: bool = all {
    isAccepting(state),
    state' = { ...state, listener: { ...state.listener, isSkipping: false }, told: [] },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:120-133
  action unbind: bool = all { state.listener.isListening, state' = unbound(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:120-133
  action unbindWhileArriving: bool = all { isAccepting(state), state' = unbound(withArrival(state)) }

  // The command comes behind the notice of a turn that accepts nothing, so nobody ever accepts the connection.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:105-133
  action unbindBetweenTurns: bool = {
    val arrived = withArrival(state)
    val skipped = turned(arrived)
    all { state.listener.isSkipping, state' = unbound(skipped) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:75-91
  action register: bool = all { state.reader.phase == Unregistered, state' = registered(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:93-94
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:113
  action resumeReading: bool = all { isAlive(state), state' = resumed(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:96-97
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:112
  action suspendReading: bool = all { isAlive(state), state' = suspended(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:114
  action peerSends: bool = {
    nondet bytes = 1.to(3).oneOf()
    all { canSend(state, bytes), state' = notified(withBytes({ ...state, told: [] }, bytes)) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:297-302
  action peerCloses: bool = all {
    canSend(state, 0),
    state' = notified({ ...state, reader: { ...state.reader, isPeerDone: true }, told: [] }),
  }

  // The command reads, and the notice that comes after it reads once more.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:113-114
  action resumeReadingWhileReady: bool = {
    nondet bytes = 1.to(3).oneOf()
    all {
      state.reader.isReading,
      canSend(state, bytes),
      state' = resumedWhileReady(state, bytes),
    }
  }

  // The notice comes after the command, and the connection does not read.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:249-264
  action suspendReadingWhileReady: bool = {
    nondet bytes = 1.to(3).oneOf()
    all {
      state.reader.isReading,
      canSend(state, bytes),
      state' = reading(withBytes(suspended(state), bytes)),
    }
  }

  // fraktor-added: a walk goes on when nothing is left to happen in it.
  action rest: bool = all {
    not(state.listener.isListening),
    not(isAlive(state)),
    state' = { ...state, told: [] },
  }

  // fraktor-added: what happens to a listener that stays.
  action listeningStep: bool = any {
    nextTurn,
    all {
      not(isBetweenTurns(state)),
      any { arrive, resumeAccepting, resumeAcceptingWhileArriving, resumeAcceptingBetweenTurns, acceptBreaks },
    },
  }

  // fraktor-added: what happens to a connection that stays.
  action readingStep: bool = all {
    not(isBetweenTurns(state)),
    any { register, resumeReading, suspendReading, peerSends, resumeReadingWhileReady, suspendReadingWhileReady },
  }

  // fraktor-added: what ends a listener or a connection.
  action endingStep: bool = all {
    not(isBetweenTurns(state)),
    any { peerCloses, unbind, unbindWhileArriving, unbindBetweenTurns },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { listeningStep, readingStep, endingStep, rest }

  // fraktor-added: the steps of a listener and a connection that nobody ends.
  action lastingStep: bool = any { listeningStep, readingStep }

  // fraktor-added: the steps around a turn that accepts nothing. They are rare in the walks of the other steps.
  action turnStep: bool = any {
    nextTurn,
    all {
      not(isBetweenTurns(state)),
      any { arrive, resumeAccepting, resumeAcceptingBetweenTurns, unbindBetweenTurns, resumeReading },
    },
    rest,
  }

  // fraktor-added: negative control, a credit of one is added to the one that is left, and two connections come.
  action mutantAddCredit: bool = all {
    state.isPull,
    isFresh(state),
    state.limit == 2,
    state.listener.credit == 1,
    state' = accepting(withArrival(withArrival(withCredit(state, state.listener.credit + 1)))),
  }

  // fraktor-added: negative control, a listener without credit accepts.
  action mutantAcceptUnasked: bool = all {
    state.isPull,
    isFresh(state),
    state.listener.credit == 0,
    state' = accepting(withArrival(withCredit(state, 1))),
  }

  // fraktor-added: negative control, a connection that arrives while the credit is taken away is closed.
  action mutantLoseArrival: bool = all { state.isPull, isAccepting(state), state' = withCredit(state, 0) }

  // fraktor-added: negative control, a connection that finds no place gives its credit back.
  action mutantRefundDropped: bool = all {
    state.isPull,
    isAccepting(state),
    free(state) == 0,
    state.listener.credit == 1,
    state' = { ...state, dropped: state.dropped + 1, told: [] },
  }

  // fraktor-added: negative control, a connection in pull mode reads on although nobody asked.
  action mutantReadOn: bool = all {
    state.isPull,
    state.reader.phase == Registered,
    state.reader.inbox > BUFFER,
    state' = reading(resumed(state)),
  }

  // fraktor-added: negative control, a notice reads although the connection is suspended.
  action mutantReadSuspended: bool = all {
    not(isBetweenTurns(state)),
    state.reader.isReading,
    canSend(state, 1),
    state' = pulled({ ...withBytes(state, 1), told: [] }),
  }

  // fraktor-added: negative control, a push listener accepts in the turn that its limit of zero governs.
  action mutantIgnoreZeroCreditDeferral: bool = {
    val arrived = withArrival(state)
    all { state.listener.isSkipping, state' = accepting(arrived) }
  }

  // fraktor-added: negative control, a push listener accepts before the `Unbind` that comes between the two turns.
  action mutantAcceptBeforeUnbind: bool = {
    val arrived = withArrival(state)
    val eager = accepting(arrived)
    all { state.listener.isSkipping, state' = { ...unbound(eager), told: eager.told.append(Unbound) } }
  }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepAddCredit: bool = any { resumeAccepting, mutantAddCredit }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepAcceptUnasked: bool = any { listeningStep, mutantAcceptUnasked }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepLoseArrival: bool = any { listeningStep, mutantLoseArrival }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepRefundDropped: bool = any { listeningStep, mutantRefundDropped }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepReadOn: bool = any { lastingStep, mutantReadOn }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepReadSuspended: bool = any { lastingStep, mutantReadSuspended }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepIgnoreZeroCreditDeferral: bool = any { resumeAccepting, mutantIgnoreZeroCreditDeferral }

  // fraktor-added: the walks that a negative control is in. The connection stays when the listener has ended.
  action mutantStepAcceptBeforeUnbind: bool = any { resumeAccepting, resumeReading, mutantAcceptBeforeUnbind }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:369
  val capacityIsKept: bool = free(state) >= 0

  // In pull mode a connection waits only for a credit. In push mode only the one of the last notice waits, and only
  // for the next turn.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:104-111
  val waitsOnlyWithoutCredit: bool = and {
    state.listener.credit >= 0,
    state.isPull implies not(state.listener.isSkipping),
    state.listener.waiting > 0 implies (if (state.isPull) state.listener.credit == 0 else state.listener.waiting == 1),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:249-252
  val suspendedAsksForNothing: bool = state.reader.isSuspended implies not(state.reader.isReading)

  // Bytes and the end wait only for a connection that has not asked for them.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:278-290
  val readsWhatItAskedFor: bool = state.reader.isReading implies not(isReadable(state))

  // fraktor-added: every rule of the contract.
  val invariant: bool = and { capacityIsKept, waitsOnlyWithoutCredit, suspendedAsksForNothing, readsWhatItAskedFor }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala:85-117
  run acceptsOnlyWhatItIsAskedForTest = (state' = bound(true, 2))
    .then(arrive).expect(state.told == [] and state.listener.waiting == 1 and invariant)
    .then(state' = accepting(withCredit(state, 1))).expect(state.told == [Connected] and not(isAccepting(state)))
    .then(state' = accepting(withCredit(state, 2))).expect(isAccepting(state) and invariant)
    .then(arrive).expect(state.told == [Connected] and isAccepting(state) and invariant)
    .then(arrive).expect(state.dropped == 1 and not(isAccepting(state)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:109-111
  run creditIsReplacedTest = (state' = accepting(withCredit(bound(true, 2), 3)))
    .then(state' = accepting(withCredit(state, 1))).expect(state.listener.credit == 1 and invariant)
    .then(state' = accepting(withArrival(withCredit(state, -1))))
    .expect(state.listener.credit == 0 and state.listener.waiting == 1 and state.told == [] and invariant)

  // One turn accepts nothing, and the next one has the whole limit again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:105-111
  run zeroDefersOneTurnTest = (state' = withCredit(bound(false, 2), 0))
    .then(arrive).expect(state.told == [] and state.started == 0 and isBetweenTurns(state) and invariant)
    .then(nextTurn).expect(state.told == [Connected] and not(isBetweenTurns(state)) and invariant)
    .then(arrive).expect(state.told == [Connected] and state.started == 2 and invariant)

  // A second zero between the turns defers once more.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:105-111
  run zeroBetweenTurnsDefersAgainTest = (state' = withCredit(bound(false, 1), 0))
    .then(arrive).then(state' = withCredit(state, -1))
    .then(nextTurn).expect(state.told == [] and isBetweenTurns(state) and invariant)
    .then(nextTurn).expect(state.told == [Connected] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:105-133
  run unbindBetweenTurnsAcceptsNothingTest = (state' = withCredit(bound(false, 1), 0))
    .then(unbindBetweenTurns)
    .expect(state.told == [Unbound] and state.started == 0 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala:69-83
  run pushAcceptsEverythingTest = (state' = bound(false, 2))
    .then(arrive).expect(state.told == [Connected] and isAccepting(state) and invariant)
    .then(state' = accepting(withCredit(state, 1))).expect(isAccepting(state) and invariant)
    .then(arrive).expect(state.told == [Connected] and isAccepting(state) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala:119-127
  run unbindEndsWhatWaitsTest = (state' = bound(true, 1))
    .then(arrive).then(unbind).expect(state.told == [Unbound] and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:363-425
  run readsOnePartForEachRequestTest = (state' = accepting(withArrival(withCredit(bound(true, 1), 1))))
    .then(state' = withBytes(state, 3)).then(register).expect(state.told == [] and invariant)
    .then(resumeReading).expect(state.told == [Received(2)] and not(state.reader.isReading) and invariant)
    .then(resumeReading).expect(state.told == [Received(1)] and not(state.reader.isReading) and invariant)
    .then(resumeReading).expect(state.told == [] and state.reader.isReading and invariant)
    .then(peerSends).expect(state.told.length() == 1 and not(state.reader.isReading) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:88-97
  run resumesBeforeTheRegistrationTest = (state' = accepting(withArrival(withCredit(bound(true, 1), 1))))
    .then(resumeReading).expect(state.told == [] and not(state.reader.isReading))
    .then(register).expect(state.told == [] and state.reader.isReading and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:88-97
  run pushForgetsAnEarlySuspensionTest = (state' = accepting(withArrival(bound(false, 1))))
    .then(suspendReading).then(register).expect(state.reader.isReading and invariant)
    .then(suspendReading).then(peerCloses).expect(state.told == [] and invariant)
    .then(resumeReading).expect(state.told == [PeerClosed] and state.reader.phase == Ended and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:113-114
  run aLateNoticeReadsOnceMoreTest = (state' = registered(resumed(accepting(withArrival(withCredit(bound(true, 1), 1))))))
    .then(resumeReadingWhileReady).expect(state.told.length() >= 1 and state.reader.inbox == 0 and invariant)

  // fraktor-added: the negative control breaks no invariant, and the replay shows the credit.
  run mutantAddCreditTest = (state' = accepting(withCredit(bound(true, 2), 1)))
    .then(mutantAddCredit).expect(state.told == [Connected, Connected])

  // fraktor-added: the replay shows the connection.
  run mutantAcceptUnaskedTest = (state' = bound(true, 1)).then(mutantAcceptUnasked).expect(state.started == 1)

  // fraktor-added: the replay shows that the connection waits.
  run mutantLoseArrivalTest = (state' = accepting(withCredit(bound(true, 1), 1)))
    .then(mutantLoseArrival).expect(state.listener.waiting == 0)

  // fraktor-added: the replay shows the credit.
  run mutantRefundDroppedTest = (state' = accepting(withCredit(accepting(withArrival(withCredit(bound(true, 1), 1))), 1)))
    .then(mutantRefundDropped).expect(state.listener.credit == 1 and state.dropped == 1)

  // fraktor-added: the replay shows the second part.
  run mutantReadOnTest = (state' = registered(withBytes(accepting(withArrival(withCredit(bound(true, 1), 1))), 3)))
    .then(mutantReadOn).expect(state.told == [Received(2), Received(1)])

  // fraktor-added: the replay shows the bytes.
  run mutantReadSuspendedTest = (state' = registered(accepting(withArrival(bound(false, 1)))))
    .then(mutantReadSuspended).expect(state.told == [Received(1)])

  // fraktor-added: the replay shows that the connection waits between the turns.
  run mutantIgnoreZeroCreditDeferralTest = (state' = withCredit(bound(false, 1), 0))
    .then(mutantIgnoreZeroCreditDeferral).expect(state.told == [Connected] and state.listener.waiting == 0)

  // fraktor-added: the replay shows that nobody accepts the connection.
  run mutantAcceptBeforeUnbindTest = (state' = withCredit(bound(false, 1), 0))
    .then(mutantAcceptBeforeUnbind).expect(state.told == [Connected, Unbound] and state.dropped == 0)
}
