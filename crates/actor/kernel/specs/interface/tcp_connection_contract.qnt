// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What the users of `IO(Tcp)` see of a listener and of its connections in push mode.
//
// Every step is one message to an actor of the extension, or one answer of the host. A command that finds no
// place comes back to its commander. A connection keeps at most one write that is not finished, and turns every
// other one down. An element of a write is acknowledged when the host has taken all of its bytes. A connection
// tells how it ended only after the host has closed its socket.
//
// The host is a port, so it answers a bind, a connect and a close later, in a step of its own. Pull mode, the
// half-close and the transfer of files are outside this contract. `io_socket_option_contract` has the options.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:50-504
// impl: actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:59-164
// impl: actor/src/main/scala/org/apache/pekko/io/TcpIncomingConnection.scala:30-46
// impl: actor/src/main/scala/org/apache/pekko/io/TcpOutgoingConnection.scala:52-165
// impl: actor/src/main/scala/org/apache/pekko/io/TcpManager.scala:61-69
// spec: actor-tests/src/test/scala/org/apache/pekko/io/CapacityLimitSpec.scala:29-48
// spec: actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala:38-144
// spec: actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:102-917
// Differences: the options of a user, below.
//
// CAUTION (2026-12-30, #3745): Pekko hands the socket to options that a user defines. `no_std` has no socket type
// that all hosts share, so `Bind` and `Connect` take the standard options alone, and the transport applies them.
// An option that fails before the connect ends the attempt as in Pekko (`connectBreaks`).
// Recorded in docs/pekko-differences/3745-io-user-defined-socket-option-hooks.yaml.
module tcp_connection_contract {
  // fraktor-added: the bytes of one buffer. A longer element is read or written in parts.
  pure val BUFFER = 2

  // fraktor-added: `finish-connect-retries` of the model.
  pure val RETRIES = 1

  // fraktor-added: the numbers of the connections. The listener has the number 0 as a sender.
  pure val CONNECTIONS = Set(1, 2)

  // fraktor-added: a connection that was never started.
  pure val UNUSED: Connection = {
    kind: Outgoing,
    phase: Unused,
    pending: [],
    writer: Writer,
    isSuspended: false,
    resumer: Nobody,
    isReading: false,
    sent: 0,
    notified: [],
  }

  // Who talks to a connection. The commander sent `Connect`, or is the handler of the `Bind`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpOutgoingConnection.scala:37-41
  type Party = Commander | Handler | Writer | Closer

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:54
  type Resumer = Nobody | Waiting(Party)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpIncomingConnection.scala:30-46
  type Kind = Incoming | Outgoing

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Tcp.scala:262
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Tcp.scala:356
  type Ack = NoAck | Token(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Tcp.scala:356
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Tcp.scala:397
  type Element = { size: int, ack: Ack }

  // The writes that the model sends.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:180-311
  type Command = Short | Silent | EmptyAcked | EmptySilent | Compound

  // How a connection ends. `Refused` is the `CommandFailed` for its `Connect`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Tcp.scala:540-605
  type End = ByClose | ByAbort | ByPeer | ByError | Refused

  // `Connecting` has the retries that are left. `Closing`: the host is closing the socket, and the connection
  // waits for it. `Leaving`: the connection has stopped already, and nobody hears of the socket any more.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:74-216
  type Phase = Unused | Connecting(int) | AwaitingRegister | Open | Draining(End) | Closing(End) | Leaving | Ended

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:98-133
  type ListenerPhase = NoListener | Binding | Listening | Unbinding | ListenerLeaving

  // What the host does with the bytes of a write: it takes some of them, or finds the connection broken.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:475-501
  type Taking = Takes(int) | Breaks

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Tcp.scala:451-605
  type Event =
    | Bound
    | Unbound
    | BindFailed
    | Connected
    | ConnectFailed
    | Received(int)
    | Acked(int)
    | WriteFailed
    | WritingResumed
    | ResumeFailed
    | Closed
    | Aborted
    | PeerClosed
    | ErrorClosed

  // An event with its receiver and its sender. The sender of a refusal is not part of the contract, and has the
  // number -1.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:421-433
  type Notice = { to: Party, from: int, event: Event }

  // `pending` has the elements that are not finished, with the bytes that are left. `notified` has who hears of
  // the end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:50-57
  type Connection = {
    kind: Kind,
    phase: Phase,
    pending: List[Element],
    writer: Party,
    isSuspended: bool,
    resumer: Resumer,
    isReading: bool,
    sent: int,
    notified: List[Party],
  }

  // `dropped` counts the accepted sockets that found no place. `told` has the events of the last step.
  // fraktor-added: one record for what the users and the host can see.
  type State = {
    limit: int,
    listener: ListenerPhase,
    connections: (Connection, Connection),
    dropped: int,
    told: List[Notice],
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: nothing is started yet.
  pure def created(limit: int): State = {
    limit: limit,
    listener: NoListener,
    connections: (UNUSED, UNUSED),
    dropped: 0,
    told: [],
  }

  // fraktor-added: connections are numbered from one.
  pure def connectionOf(s: State, number: int): Connection = if (number == 1) s.connections._1 else s.connections._2

  // fraktor-added: the state with one connection replaced, and with what the step tells.
  pure def replacing(s: State, number: int, connection: Connection, told: List[Notice]): State = {
    pure val replacement = connection
    {
      ...s,
      connections: (
        if (number == 1) replacement else s.connections._1,
        if (number == 2) replacement else s.connections._2,
      ),
      told: told,
    }
  }

  // fraktor-added: the smaller number.
  pure def smaller(a: int, b: int): int = if (a < b) a else b

  // Whether the actor of the connection is there and takes a place.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:332-334
  pure def isAlive(connection: Connection): bool = match connection.phase {
    | Unused => false
    | Leaving => false
    | Ended => false
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:332-334
  pure def isListenerAlive(s: State): bool = match s.listener {
    | NoListener => false
    | ListenerLeaving => false
    | _ => true
  }

  // fraktor-added: the actors that have a place.
  pure def places(s: State): int =
    (if (isListenerAlive(s)) 1 else 0) + (if (isAlive(s.connections._1)) 1 else 0)
      + (if (isAlive(s.connections._2)) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:369
  pure def hasPlace(s: State): bool = places(s) < s.limit

  // fraktor-added: the number of the next connection, or 0 when the model has none left.
  pure def vacancy(s: State): int =
    if (s.connections._1.phase == Unused) 1 else if (s.connections._2.phase == Unused) 2 else 0

  // fraktor-added: what a command does that the model can follow. A refusal needs no connection.
  pure def isFollowed(s: State): bool = not(hasPlace(s)) or vacancy(s) > 0

  // fraktor-added: the elements of a command.
  pure def elementsOf(command: Command): List[Element] = match command {
    | Short => [{ size: 2, ack: Token(1) }]
    | Silent => [{ size: 1, ack: NoAck }]
    | EmptyAcked => [{ size: 0, ack: Token(1) }]
    | EmptySilent => [{ size: 0, ack: NoAck }]
    | Compound => [{ size: 3, ack: Token(1) }, { size: 0, ack: Token(2) }, { size: 1, ack: Token(3) }]
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:491-494
  pure def ackNotice(number: int, writer: Party, ack: Ack): List[Notice] = match ack {
    | NoAck => []
    | Token(token) => [{ to: writer, from: number, event: Acked(token) }]
  }

  // Leaves out the empty elements at the head, and acknowledges them. No two of them follow each other in the
  // commands of the model.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:439-452
  pure def withoutEmptyHead(number: int, writer: Party, elements: List[Element]): (List[Element], List[Notice]) =
    if (elements.length() > 0 and elements.head().size == 0)
      (elements.tail(), ackNotice(number, writer, elements.head().ack))
    else (elements, [])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:564
  pure def endEvent(end: End): Event = match end {
    | ByClose => Closed
    | ByAbort => Aborted
    | ByPeer => PeerClosed
    | ByError => ErrorClosed
    | Refused => ConnectFailed
  }

  // fraktor-added: a receiver is told once, however many parts it has.
  pure def including(parties: List[Party], party: Party): List[Party] =
    if (parties.indices().exists(i => parties[i] == party)) parties else parties.append(party)

  // The writer of an unfinished write hears of the end, then the handler, then who asked for it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:407-409
  pure def audience(connection: Connection, parties: List[Party]): List[Party] = {
    pure val writers = if (connection.pending.length() > 0) [connection.writer] else []
    parties.foldl(writers, (acc, party) => including(acc, party))
  }

  // The host is asked to close the socket.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:388-402
  pure def closing(connection: Connection, end: End, parties: List[Party]): Connection = {
    ...connection,
    phase: Closing(end),
    isReading: false,
    notified: audience(connection, parties),
  }

  // The actor stops without a word, and the host resets the socket.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:404-434
  pure def left(connection: Connection): Connection =
    { ...connection, phase: Leaving, isReading: false, pending: [], resumer: Nobody }

  // Closes at once, or after the write that is not finished. An abort does not wait.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:315-344
  pure def ending(connection: Connection, end: End, parties: List[Party]): Connection =
    if (end != ByAbort and connection.pending.length() > 0)
      { ...connection, phase: Draining(end), notified: parties }
    else closing(connection, end, parties)

  // Who is told of the end beside the writer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:346-348
  pure def closers(handler: Party, closer: Party): List[Party] = including([handler], closer)

  // The connection after it wrote what the host took. It writes one element in a turn, and then waits.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:475-501
  pure def written(number: int, connection: Connection, room: int): (Connection, List[Notice]) = {
    pure val first = connection.pending.head()
    pure val taken = smaller(room, first.size)
    pure val sent = { ...connection, sent: connection.sent + taken }
    if (taken < first.size)
      ({ ...sent, pending: [{ ...first, size: first.size - taken }].concat(connection.pending.tail()) }, [])
    else {
      pure val rest = withoutEmptyHead(number, connection.writer, connection.pending.tail())
      ({ ...sent, pending: rest._1 }, ackNotice(number, connection.writer, first.ack).concat(rest._2))
    }
  }

  // Only the handler hears of an error, and the writer of an unfinished write.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:350-353
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:500
  pure def broken(connection: Connection): Connection = closing(connection, ByError, match connection.phase {
    | AwaitingRegister => [Commander]
    | _ => [Handler]
  })

  // Writes as far as the host goes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:475-501
  pure def withTaking(s: State, number: int, connection: Connection, taking: Taking, told: List[Notice]): State =
    match taking {
      | Breaks => replacing(s, number, broken(connection), told)
      | Takes(room) => {
        pure val after = written(number, connection, room)
        replacing(s, number, after._1, told.concat(after._2))
      }
    }

  // A connection that is not open, or that is closing, does not take a write.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:169-182
  pure def withWrite(s: State, number: int, writer: Party, command: Command, taking: Taking): State = {
    pure val connection = connectionOf(s, number)
    pure val refusal = [{ to: writer, from: number, event: WriteFailed }]
    if (connection.phase != Open) { ...s, told: [] }
    else if (connection.isSuspended) { ...s, told: refusal }
    else if (connection.pending.length() > 0)
      replacing(s, number, { ...connection, isSuspended: true }, refusal)
    else {
      pure val first = withoutEmptyHead(number, writer, elementsOf(command))
      pure val accepted = { ...connection, writer: writer, pending: first._1 }
      if (first._1.length() == 0) replacing(s, number, accepted, first._2)
      else withTaking(s, number, accepted, taking, first._2)
    }
  }

  // An open connection tells who waits that it can write again. A draining one closes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:134-137
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:160-167
  pure def drained(s: State, number: int): State = {
    pure val connection = connectionOf(s, number)
    if (connection.pending.length() > 0) s
    else match connection.phase {
      | Draining(end) => replacing(s, number, closing(connection, end, connection.notified), s.told)
      | Open => match connection.resumer {
        | Nobody => s
        | Waiting(party) => replacing(s, number, { ...connection, resumer: Nobody },
            s.told.append({ to: party, from: number, event: WritingResumed }))
      }
      | _ => s
    }
  }

  // The host can take bytes again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:134-137
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:160-167
  pure def withWritable(s: State, number: int, taking: Taking): State = match taking {
    | Breaks => withTaking(s, number, connectionOf(s, number), Breaks, [])
    | Takes(room) => drained(withTaking(s, number, connectionOf(s, number), Takes(room), []), number)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:184-199
  pure def withResume(s: State, number: int, party: Party): State = {
    pure val connection = { ...connectionOf(s, number), isSuspended: false }
    if (connection.pending.length() == 0)
      replacing(s, number, connection, [{ to: party, from: number, event: WritingResumed }])
    else if (connection.resumer == Nobody)
      replacing(s, number, { ...connection, resumer: Waiting(party) }, [])
    else replacing(s, number, connection, [{ to: party, from: number, event: ResumeFailed }])
  }

  // The bytes that are there come in parts of the size of a buffer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:263-307
  pure def receivedNotices(number: int, bytes: int): List[Notice] =
    if (bytes == 0) []
    else if (bytes <= BUFFER) [{ to: Handler, from: number, event: Received(bytes) }]
    else [
      { to: Handler, from: number, event: Received(BUFFER) },
      { to: Handler, from: number, event: Received(bytes - BUFFER) },
    ]

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:75-96
  pure def withRegistered(s: State, number: int, bytes: int): State =
    replacing(s, number, { ...connectionOf(s, number), phase: Open, isReading: true }, receivedNotices(number, bytes))

  // The end of the stream takes the place of the end that the connection drains for.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:300-302
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:326-330
  pure def withPeerEnd(s: State, number: int): State = {
    pure val connection = { ...connectionOf(s, number), isReading: false }
    pure val parties = match connection.phase {
      | Draining(_) => connection.notified
      | _ => [Handler]
    }
    replacing(s, number, ending(connection, ByPeer, parties), [])
  }

  // The handler of a connection that nobody registered for is its commander.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:98-100
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:315-344
  pure def withClose(s: State, number: int, end: End, closer: Party): State = {
    pure val connection = connectionOf(s, number)
    match connection.phase {
      | AwaitingRegister => replacing(s, number, ending(connection, end, closers(Commander, closer)), [])
      | Open => replacing(s, number, ending(connection, end, closers(Handler, closer)), [])
      | Draining(_) =>
        if (end == ByAbort) replacing(s, number, closing(connection, end, closers(Handler, closer)), [])
        else { ...s, told: [] }
      | _ => { ...s, told: [] }
    }
  }

  // The attempt of a connection has failed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpOutgoingConnection.scala:61-62
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpOutgoingConnection.scala:149-153
  pure def withAttemptFailed(s: State, number: int): State = {
    pure val connection = connectionOf(s, number)
    replacing(s, number, match connection.kind {
      | Outgoing => closing(connection, Refused, [Commander])
      | Incoming => left(connection)
    }, [])
  }

  // The host has closed the socket.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:210-216
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:404-434
  pure def withClosed(s: State, number: int): State = {
    pure val connection = connectionOf(s, number)
    pure val told: List[Notice] = match connection.phase {
      | Closing(end) => connection.notified.foldl([],
          (acc, party) => acc.append({ to: party, from: number, event: endEvent(end) }))
      | _ => []
    }
    replacing(s, number, { ...left(connection), phase: Ended, notified: [] }, told)
  }

  // fraktor-added: a new connection that the host has begun to open.
  pure def started(s: State, kind: Kind): State =
    replacing(s, vacancy(s), { ...UNUSED, kind: kind, phase: Connecting(RETRIES) }, [])

  // fraktor-added: a refused command. The contract does not say who the sender is.
  pure def refusal(event: Event): List[Notice] = [{ to: Commander, from: -1, event: event }]

  // fraktor-added: an outgoing connection that is registered.
  pure def opened(limit: int): State =
    withRegistered(replacing(started(created(limit), Outgoing), 1, { ...UNUSED, phase: AwaitingRegister }, []), 1, 0)

  // fraktor-added: the connections in a phase that `accepts`.
  pure def those(s: State, accepts: Connection => bool): Set[int] = CONNECTIONS.filter(number => {
    pure val connection = connectionOf(s, number)
    accepts(connection)
  })

  // fraktor-added: whether the attempt is not decided.
  pure def isConnecting(connection: Connection): bool = match connection.phase {
    | Connecting(_) => true
    | _ => false
  }

  // fraktor-added: whether the host still has the socket and closes it.
  pure def isWithHost(connection: Connection): bool = match connection.phase {
    | Closing(_) => true
    | Leaving => true
    | _ => false
  }

  // fraktor-added: whether the host was asked to say when it takes bytes again.
  pure def isWriting(connection: Connection): bool = match connection.phase {
    | Open => connection.pending.length() > 0
    | Draining(_) => connection.pending.length() > 0
    | _ => false
  }

  // fraktor-added: a rule that both connections keep.
  pure def both(s: State, holds: Connection => bool): bool = and { holds(s.connections._1), holds(s.connections._2) }

  // fraktor-added: whether an attempt or a connection has ended.
  pure def hasEnded(s: State): bool = those(s, c => c.phase == Ended) != Set()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Tcp.scala:636
  action init: bool = {
    nondet limit = 1.to(3).oneOf()
    state' = created(limit)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:59-102
  action bind: bool = {
    nondet hostOpens = Set(true, false).oneOf()
    all {
      state.listener == NoListener or not(hasPlace(state)),
      state' =
        if (hasPlace(state) and hostOpens) { ...state, listener: Binding, told: [] }
        else if (hasPlace(state)) { ...state, told: [{ to: Commander, from: 0, event: BindFailed }] }
        else { ...state, told: refusal(BindFailed) },
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:98-102
  action bound: bool = all {
    state.listener == Binding,
    state' = { ...state, listener: Listening, told: [{ to: Commander, from: 0, event: Bound }] },
  }

  // The host could not make the socket listen.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:82-93
  action bindBreaks: bool = all {
    state.listener == Binding,
    state' = { ...state, listener: ListenerLeaving, told: [{ to: Commander, from: 0, event: BindFailed }] },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:120-127
  action unbind: bool = all {
    state.listener == Listening,
    state' = { ...state, listener: Unbinding, told: [] },
  }

  // The host has closed the listening socket.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:128-133
  action listenerClosed: bool = all {
    state.listener == Unbinding or state.listener == ListenerLeaving,
    state' = {
      ...state,
      listener: NoListener,
      told: if (state.listener == Unbinding) [{ to: Commander, from: 0, event: Unbound }] else [],
    },
  }

  // A listener takes a socket, and closes it when no place is left.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:113-118
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpListener.scala:135-152
  action accept: bool = all {
    state.listener == Listening,
    isFollowed(state),
    state' =
      if (hasPlace(state)) started(state, Incoming)
      else { ...state, dropped: state.dropped + 1, told: [] },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpOutgoingConnection.scala:52-59
  action connect: bool = {
    nondet hostOpens = Set(true, false).oneOf()
    all {
      isFollowed(state),
      state' =
        if (not(hasPlace(state))) { ...state, told: refusal(ConnectFailed) }
        else if (hostOpens) started(state, Outgoing)
        else replacing(state, vacancy(state), { ...UNUSED, phase: Ended },
          [{ to: Commander, from: vacancy(state), event: ConnectFailed }]),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:221-246
  action connected: bool = {
    nondet number = those(state, isConnecting).oneOf()
    state' = replacing(state, number, { ...connectionOf(state, number), phase: AwaitingRegister },
      [{ to: Commander, from: number, event: Connected }])
  }

  // The host found the socket ready, and the connect is not finished.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpOutgoingConnection.scala:128-143
  action connectPending: bool = {
    nondet number = those(state, c => c.kind == Outgoing and isConnecting(c)).oneOf()
    state' = match connectionOf(state, number).phase {
      | Connecting(left) =>
        if (left > 0) replacing(state, number, { ...connectionOf(state, number), phase: Connecting(left - 1) }, [])
        else withAttemptFailed(state, number)
      | _ => state
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpOutgoingConnection.scala:64-72
  action connectBreaks: bool = {
    nondet number = those(state, isConnecting).oneOf()
    state' = withAttemptFailed(state, number)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpOutgoingConnection.scala:144-153
  action connectTimeout: bool = {
    nondet number = those(state, c => c.kind == Outgoing and isConnecting(c)).oneOf()
    state' = withAttemptFailed(state, number)
  }

  // Bytes that came before the registration are read at once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:75-96
  action register: bool = {
    nondet number = those(state, c => c.phase == AwaitingRegister).oneOf()
    nondet bytes = 0.to(3).oneOf()
    state' = withRegistered(state, number, bytes)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:102-106
  action registerTimeout: bool = {
    nondet number = those(state, c => c.phase == AwaitingRegister).oneOf()
    state' = replacing(state, number, left(connectionOf(state, number)), [])
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:263-307
  action readable: bool = {
    nondet number = those(state, c => c.isReading).oneOf()
    nondet bytes = 0.to(3).oneOf()
    state' = { ...state, told: receivedNotices(number, bytes) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:300-302
  action peerCloses: bool = {
    nondet number = those(state, c => c.isReading).oneOf()
    state' = withPeerEnd(state, number)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:304-306
  action peerResets: bool = {
    nondet number = those(state, c => c.isReading).oneOf()
    state' = replacing(state, number, broken(connectionOf(state, number)), [])
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:169-182
  action write: bool = {
    nondet number = those(state, c => isAlive(c) and not(isConnecting(c))).oneOf()
    nondet writer = Set(Handler, Writer).oneOf()
    nondet command = Set(Short, Silent, EmptyAcked, EmptySilent, Compound).oneOf()
    nondet taking = Set(Takes(0), Takes(1), Takes(2), Takes(3), Breaks).oneOf()
    state' = withWrite(state, number, writer, command, taking)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:160-167
  action writable: bool = {
    nondet number = those(state, isWriting).oneOf()
    nondet taking = Set(Takes(0), Takes(1), Takes(2), Takes(3), Breaks).oneOf()
    state' = withWritable(state, number, taking)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:184-199
  action resumeWriting: bool = {
    nondet number = those(state, c => c.phase == Open).oneOf()
    nondet party = Set(Handler, Writer).oneOf()
    state' = withResume(state, number, party)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:98-100
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:115
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:147
  action close: bool = {
    nondet number = those(state, c => isAlive(c) and not(isConnecting(c))).oneOf()
    nondet closer = Set(Handler, Closer).oneOf()
    state' = withClose(state, number, ByClose, closer)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:98-100
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:115
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:147
  action abort: bool = {
    nondet number = those(state, c => isAlive(c) and not(isConnecting(c))).oneOf()
    nondet closer = Set(Handler, Closer).oneOf()
    state' = withClose(state, number, ByAbort, closer)
  }

  // The handler of an open connection stops.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:60-64
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:75-79
  action handlerStops: bool = {
    nondet number = those(state, c => c.phase == Open).oneOf()
    state' = replacing(state, number, left(connectionOf(state, number)), [])
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:210-216
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:404-434
  action closed: bool = {
    nondet number = those(state, isWithHost).oneOf()
    state' = withClosed(state, number)
  }

  // fraktor-added: a walk goes on when nothing is left to happen in it.
  action rest: bool = all { CONNECTIONS.forall(n => connectionOf(state, n).phase == Ended), state' = { ...state, told: [] } }

  // fraktor-added: what happens to a listener.
  action listenerStep: bool = any { bind, bound, bindBreaks, unbind, listenerClosed }

  // fraktor-added: what ends an attempt, or delays it.
  action failingStep: bool = any { connectPending, connectBreaks, connectTimeout, registerTimeout }

  // fraktor-added: a walk without a further connect goes on when nothing is left to happen in it.
  action restAfterAnEnd: bool = all {
    hasEnded(state),
    CONNECTIONS.forall(n => connectionOf(state, n).phase == Ended or connectionOf(state, n).phase == Unused),
    state' = { ...state, told: [] },
  }

  // The steps of a connect, for the replay on a system that runs itself. No connect follows an end: the selection
  // handler frees a place when it handles the `Terminated` of the worker, and nobody outside sees when that is.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:332-334
  action connectStep: bool = any {
    all { not(hasEnded(state)), connect },
    connected,
    connectPending,
    connectBreaks,
    abort,
    closed,
    restAfterAnEnd,
  }

  // fraktor-added: what ends a connection.
  action endingStep: bool = any { peerCloses, peerResets, close, abort, handlerStops }

  // fraktor-added: next-state relation of the model. A walk takes each group equally often.
  action step: bool = any {
    listenerStep,
    failingStep,
    endingStep,
    accept,
    connect,
    connected,
    register,
    readable,
    write,
    writable,
    resumeWriting,
    closed,
    rest,
  }

  // fraktor-added: the steps of connections that live long enough to be written to.
  action transferStep: bool = any { connect, connected, register, readable, write, writable, resumeWriting, closed, rest }

  // fraktor-added: the steps of connections that end while they are used.
  action closingStep: bool = any {
    connect,
    connected,
    register,
    readable,
    write,
    writable,
    resumeWriting,
    endingStep,
    closed,
    rest,
  }

  // fraktor-added: the steps that fill and free the places.
  action capacityStep: bool = any { bind, bound, unbind, listenerClosed, accept, connect, connected, register, close, closed }

  // fraktor-added: negative control, a short write is acknowledged before the host has taken all of it.
  action mutantAckEarly: bool = {
    nondet number = those(state, c => c.phase == Open and isWriting(c) and c.pending.head().size > 1).oneOf()
    state' = {
      val after = withWritable(state, number, Takes(1))
      { ...after, told: ackNotice(number, connectionOf(state, number).writer, Token(1)) }
    }
  }

  // fraktor-added: negative control, a second write is taken and lost without a word.
  action mutantHideRefusal: bool = {
    nondet number = those(state, c => c.phase == Open and c.pending.length() > 0).oneOf()
    state' = { ...withWrite(state, number, Writer, Short, Takes(0)), told: [] }
  }

  // fraktor-added: negative control, a drained connection forgets that its writer has to resume it.
  action mutantForgetSuspension: bool = {
    nondet number = those(state, c => c.phase == Open and c.isSuspended and c.pending.length() == 0).oneOf()
    state' = withWrite(replacing(state, number, { ...connectionOf(state, number), isSuspended: false }, []), number, Writer, Silent, Takes(1))
  }

  // fraktor-added: negative control, a close does not wait for the write that is not finished.
  action mutantCloseCutsWrite: bool = {
    nondet number = those(state, c => c.phase == Open and c.pending.length() > 0).oneOf()
    state' = replacing(state, number, closing(connectionOf(state, number), ByClose, [Handler]), [])
  }

  // fraktor-added: negative control, a connection starts although every place is taken.
  action mutantExceedCapacity: bool = all {
    not(hasPlace(state)),
    vacancy(state) > 0,
    state' = started(state, Outgoing),
  }

  // fraktor-added: negative control, the requester hears of the unbind before the socket is closed.
  action mutantUnboundEarly: bool = all {
    state.listener == Listening,
    state' = { ...state, listener: Unbinding, told: [{ to: Commander, from: 0, event: Unbound }] },
  }

  // fraktor-added: negative control, the writer of an unfinished write does not hear of the error.
  action mutantWriterUnheard: bool = {
    nondet number = those(state, c => c.phase == Closing(ByError) and c.notified == [Writer, Handler]).oneOf()
    state' = withClosed(replacing(state, number, { ...connectionOf(state, number), notified: [Handler] }, []), number)
  }

  // fraktor-added: negative control, a connect that is not finished is looked at again though no retry is left.
  action mutantRetryForever: bool = {
    nondet number = those(state, c => c.kind == Outgoing and c.phase == Connecting(0)).oneOf()
    state' = { ...state, told: [] }
  }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepAckEarly: bool = any { transferStep, mutantAckEarly }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepHideRefusal: bool = any { transferStep, mutantHideRefusal }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepForgetSuspension: bool = any { transferStep, mutantForgetSuspension }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepCloseCutsWrite: bool = any { transferStep, mutantCloseCutsWrite }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepExceedCapacity: bool = any { capacityStep, mutantExceedCapacity }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepUnboundEarly: bool = any { capacityStep, mutantUnboundEarly }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepWriterUnheard: bool = any { transferStep, mutantWriterUnheard }

  // fraktor-added: the steps of connects that are not finished, and the negative control.
  action mutantStepRetryForever: bool = any { connect, connectPending, closed, mutantRetryForever, rest }

  // fraktor-added: as `mutantStepRetryForever`, and no connect follows an end, as in `connectStep`.
  action mutantConnectStepRetryForever: bool = any {
    all { not(hasEnded(state)), connect },
    connectPending,
    closed,
    mutantRetryForever,
    restAfterAnEnd,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/SelectionHandler.scala:369
  val capacityIsKept: bool = places(state) <= state.limit

  // Only a connection that is open, or that drains or gives up what it had, has an unfinished write.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:69
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:126-145
  val pendingNeedsAnOpenConnection: bool = both(state, c => c.pending.length() > 0 implies match c.phase {
    | Open => true
    | Draining(_) => true
    | Closing(_) => true
    | _ => false
  })

  // An unfinished write begins with bytes that the host has not taken. A connection drains only for one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:439-452
  val pendingHasBytes: bool = both(state, c => and {
    c.pending.length() > 0 implies c.pending.head().size > 0,
    match c.phase {
      | Draining(_) => c.pending.length() > 0
      | _ => true
    },
  })

  // Who waits to write again waits for a write to finish.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:184-199
  val resumerWaitsForPending: bool = both(state, c =>
    c.phase == Open and c.resumer != Nobody implies c.pending.length() > 0)

  // Somebody hears of each end that the connection announces.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:346-348
  val endHasAnAudience: bool = both(state, c => match c.phase {
    | Closing(_) => c.notified.length() > 0
    | _ => true
  })

  // fraktor-added: every rule of the contract.
  val invariant: bool = and {
    capacityIsKept,
    pendingNeedsAnOpenConnection,
    pendingHasBytes,
    resumerWaitsForPending,
    endHasAnAudience,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/CapacityLimitSpec.scala:29-48
  run fullTransportRefusesTest = (state' = { ...started(started(created(3), Incoming), Outgoing), listener: Listening })
    .then(bind).expect(state.told == [{ to: Commander, from: -1, event: BindFailed }] and invariant)
    .then(connect).expect(state.told == [{ to: Commander, from: -1, event: ConnectFailed }] and invariant)
    .then(accept).expect(state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala:40-47
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala:119-127
  run bindAndUnbindTest = (state' = { ...created(1), listener: Binding })
    .then(bound).expect(state.told == [{ to: Commander, from: 0, event: Bound }] and invariant)
    .then(unbind).expect(state.told == [] and invariant)
    .then(listenerClosed).expect(state.told == [{ to: Commander, from: 0, event: Unbound }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpOutgoingConnection.scala:128-137
  run retriesRunOutTest = (state' = started(created(1), Outgoing))
    .then(connectPending).expect(connectionOf(state, 1).phase == Connecting(0) and invariant)
    .then(connectPending).expect(connectionOf(state, 1).phase == Closing(Refused) and invariant)
    .then(closed).expect(state.told == [{ to: Commander, from: 1, event: ConnectFailed }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:180-204
  run writeIsAckedWhenDoneTest = (state' = withWrite(opened(1), 1, Writer, Short, Takes(1)))
    .expect(state.told == [] and connectionOf(state, 1).sent == 1 and invariant)
    .then(state' = withWritable(state, 1, Takes(3)))
    .expect(state.told == [{ to: Writer, from: 1, event: Acked(1) }] and connectionOf(state, 1).sent == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:278-311
  run compoundIsAckedInOrderTest = (state' = withWrite(opened(1), 1, Writer, Compound, Takes(3)))
    .expect(and {
      state.told == [{ to: Writer, from: 1, event: Acked(1) }, { to: Writer, from: 1, event: Acked(2) }],
      connectionOf(state, 1).sent == 3,
      invariant,
    })
    .then(state' = withWritable(state, 1, Takes(1)))
    .expect(state.told == [{ to: Writer, from: 1, event: Acked(3) }] and connectionOf(state, 1).sent == 4 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:236-252
  run emptyWriteTest = (state' = withWrite(opened(1), 1, Writer, EmptyAcked, Takes(0)))
    .expect(state.told == [{ to: Writer, from: 1, event: Acked(1) }] and invariant)
    .then(state' = withWrite(state, 1, Writer, EmptySilent, Takes(0))).expect(state.told == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:757-829
  run suspendedUntilResumedTest = (state' = withWrite(opened(1), 1, Writer, Short, Takes(0)))
    .then(state' = withWrite(state, 1, Writer, EmptySilent, Takes(0)))
    .expect(state.told == [{ to: Writer, from: 1, event: WriteFailed }] and invariant)
    .then(state' = withResume(state, 1, Writer)).expect(state.told == [] and invariant)
    .then(state' = withResume(state, 1, Handler))
    .expect(state.told == [{ to: Handler, from: 1, event: ResumeFailed }] and invariant)
    .then(state' = withWritable(state, 1, Takes(2)))
    .expect(state.told == [
      { to: Writer, from: 1, event: Acked(1) },
      { to: Writer, from: 1, event: WritingResumed },
    ] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:795-829
  run suspensionOutlivesTheWriteTest = (state' = withWrite(opened(1), 1, Writer, Short, Takes(0)))
    .then(state' = withWrite(state, 1, Writer, Short, Takes(0)))
    .then(state' = withWritable(state, 1, Takes(2)))
    .then(state' = withWrite(state, 1, Writer, Short, Takes(2)))
    .expect(state.told == [{ to: Writer, from: 1, event: WriteFailed }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:427-452
  run closeWaitsForTheWriteTest = (state' = withWrite(opened(1), 1, Handler, Short, Takes(0)))
    .then(state' = withClose(state, 1, ByClose, Closer))
    .expect(connectionOf(state, 1).phase == Draining(ByClose) and invariant)
    .then(state' = withWritable(state, 1, Takes(2)))
    .expect(state.told == [{ to: Handler, from: 1, event: Acked(1) }] and invariant)
    .then(closed).expect(state.told == [
      { to: Handler, from: 1, event: Closed },
      { to: Closer, from: 1, event: Closed },
    ] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:132
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:300-302
  run peerEndReplacesTheCloseTest = (state' = withWrite(opened(1), 1, Writer, Short, Takes(0)))
    .then(state' = withClose(state, 1, ByClose, Closer))
    .then(peerCloses).expect(connectionOf(state, 1).phase == Draining(ByPeer) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:463-477
  run abortDoesNotWaitTest = (state' = withWrite(opened(1), 1, Writer, Short, Takes(0)))
    .then(state' = withClose(state, 1, ByAbort, Handler))
    .then(closed).expect(state.told == [
      { to: Writer, from: 1, event: Aborted },
      { to: Handler, from: 1, event: Aborted },
    ] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:619-631
  run brokenWriteTellsBothTest = (state' = withWrite(opened(1), 1, Writer, Short, Breaks))
    .then(closed).expect(state.told == [
      { to: Writer, from: 1, event: ErrorClosed },
      { to: Handler, from: 1, event: ErrorClosed },
    ] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:137-157
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:558-567
  run readsInPartsUntilTheEndTest = (state' = { ...opened(1), told: receivedNotices(1, 3) })
    .expect(state.told == [
      { to: Handler, from: 1, event: Received(2) },
      { to: Handler, from: 1, event: Received(1) },
    ] and invariant)
    .then(peerCloses).then(closed)
    .expect(state.told == [{ to: Handler, from: 1, event: PeerClosed }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:679-690
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:745-755
  run connectionEndsSilentlyTest = (state' = opened(1))
    .then(handlerStops).expect(connectionOf(state, 1).phase == Leaving and invariant)
    .then(closed).expect(state.told == [] and invariant)

  // fraktor-added: the negative control breaks no invariant, and the replay shows the acknowledgement.
  run mutantAckEarlyTest = (state' = withWrite(opened(1), 1, Writer, Short, Takes(0)))
    .then(mutantAckEarly).expect(connectionOf(state, 1).pending.length() == 1 and state.told.length() == 1)

  // fraktor-added: the replay shows the refusal.
  run mutantHideRefusalTest = (state' = withWrite(opened(1), 1, Writer, Short, Takes(0)))
    .then(mutantHideRefusal).expect(state.told == [] and connectionOf(state, 1).isSuspended)

  // fraktor-added: the replay shows the refusal and the bytes.
  run mutantForgetSuspensionTest = (state' = replacing(opened(1), 1, { ...connectionOf(opened(1), 1), isSuspended: true }, []))
    .then(mutantForgetSuspension).expect(connectionOf(state, 1).sent == 1)

  // fraktor-added: the replay shows that the connection still writes.
  run mutantCloseCutsWriteTest = (state' = withWrite(opened(1), 1, Writer, Short, Takes(0)))
    .then(mutantCloseCutsWrite).expect(connectionOf(state, 1).phase == Closing(ByClose))

  // fraktor-added: the negative control breaks the invariant.
  run mutantExceedCapacityTest = (state' = started(created(1), Outgoing))
    .then(mutantExceedCapacity).expect(not(capacityIsKept))

  // fraktor-added: the replay shows that nobody was told.
  run mutantUnboundEarlyTest = (state' = { ...created(1), listener: Listening })
    .then(mutantUnboundEarly).expect(state.told.length() == 1)

  // fraktor-added: the replay shows the notice of the writer.
  run mutantWriterUnheardTest = (state' = withWrite(opened(1), 1, Writer, Short, Breaks))
    .then(mutantWriterUnheard).expect(state.told.length() == 1)

  // fraktor-added: the replay shows that the connection gives up.
  run mutantRetryForeverTest = (state' = started(created(1), Outgoing))
    .then(connectPending).then(mutantRetryForever).expect(connectionOf(state, 1).phase == Connecting(0))
}
