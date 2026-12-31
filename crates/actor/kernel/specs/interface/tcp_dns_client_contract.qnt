// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What `TcpDnsClient` asks of the TCP manager and of its connection, and which answers it gives.
//
// The queries have the ids 0, 1 and 2 in turn. The name server sends the responses 0, 1 and 2 in turn.
// Each response is four pieces: the two bytes of its length and the two halves of its message. Response 0
// has records. Response 1 has them too, but it says that the name does not exist. Response 2 has none.
// A chunk of data is any number of pieces, so it may end inside a response or hold more than one.
//
// After each step the state shows what the client did in it. A failed client is restarted, as the default
// strategy of its parent does. Then the old connection says nothing more, and a response that was not
// answered is sent again over the next connection.
//
// After a failed write and after a response that cannot be read, the parent may also resume the client. Then
// the client keeps its connection and the pieces from before the failure. Nothing of the chunk that could not
// be read is kept, and the name server sends the pieces that were in it again.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:29-119
// impl: actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:373-376
// spec: actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/TcpDnsClientSpec.scala:61-159
// Differences: none.
module tcp_dns_client_contract {
  // fraktor-added: the number of the ids of the queries, and of the responses.
  pure val ID_COUNT = 3

  // fraktor-added: the most queries that wait in one run of the model.
  pure val MAX_WAITING = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:68
  pure val PREFIX_PIECES = 2

  // fraktor-added: the pieces of one response: its length and two halves of its message.
  pure val RESPONSE_PIECES = 4

  // fraktor-added: the most pieces of one chunk, which are two responses.
  pure val MAX_CHUNK = 8

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:35-59
  type Phase = Idle | Connecting | Ready(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:46-114
  type Failure = NoFailure | ConnectFailed | WriteFailed | Terminated | Unreadable

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:96-98
  type Answer = { id: int, found: bool }

  // fraktor-added: the client, the ids that come next, and what the client did in the step.
  type State = {
    phase: Phase,
    waiting: List[int],
    nextQuery: int,
    nextResponse: int,
    connects: bool,
    registers: bool,
    writes: List[int],
    answers: List[Answer],
    failure: Failure,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:35
  pure val initial: State = {
    phase: Idle,
    waiting: [],
    nextQuery: 0,
    nextResponse: 0,
    connects: false,
    registers: false,
    writes: [],
    answers: [],
    failure: NoFailure,
  }

  // fraktor-added: forgets what the step before showed.
  pure def quiet(s: State): State =
    { ...s, connects: false, registers: false, writes: [], answers: [], failure: NoFailure }

  // fraktor-added: the id that comes `count` ids after `id`.
  pure def idAfter(id: int, count: int): int = (id + count) % ID_COUNT

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:96-98
  pure def answerTo(response: int): Answer = { id: response, found: response == 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:37-62
  pure def withQuery(s: State): State = {
    pure val before = { ...quiet(s), nextQuery: idAfter(s.nextQuery, 1) }
    match s.phase {
      | Idle => { ...before, phase: Connecting, waiting: [s.nextQuery], connects: true }
      | Connecting => { ...before, waiting: s.waiting.append(s.nextQuery) }
      | Ready(_) => { ...before, writes: [s.nextQuery] }
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:48-54
  pure def withConnection(s: State): State =
    { ...quiet(s), phase: Ready(0), waiting: [], registers: true, writes: s.waiting }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:46-47
  pure def withConnectFailure(s: State): State = { ...quiet(s), failure: ConnectFailed, connects: true }

  // fraktor-added: the pieces of the next response that the client keeps.
  pure def keptPieces(s: State): int = match s.phase {
    | Idle => 0
    | Connecting => 0
    | Ready(kept) => kept
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:65-82
  pure def withPieces(s: State, kept: int, pieces: int): State = {
    pure val total = kept + pieces
    pure val complete = total / RESPONSE_PIECES
    pure val first = answerTo(s.nextResponse)
    pure val second = answerTo(idAfter(s.nextResponse, 1))
    {
      ...quiet(s),
      phase: Ready(total % RESPONSE_PIECES),
      nextResponse: idAfter(s.nextResponse, complete),
      answers: if (complete == 0) [] else if (complete == 1) [first] else [first, second],
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:65-82
  pure def withData(s: State, pieces: int): State = withPieces(s, keptPieces(s), pieces)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:76-80
  pure def withOvertakenRest(s: State): State = {
    pure val first = answerTo(s.nextResponse)
    pure val rest = answerTo(idAfter(s.nextResponse, 1))
    pure val overtaking = answerTo(idAfter(s.nextResponse, 2))
    { ...quiet(s), phase: Ready(0), answers: [first, overtaking, rest] }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:63-64
  pure def failed(s: State, failure: Failure): State = { ...quiet(s), phase: Idle, failure: failure }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:373-376
  pure def resumed(s: State, failure: Failure): State = { ...quiet(s), failure: failure }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:83-85
  pure def withClose(s: State): State = { ...quiet(s), phase: Idle }

  // fraktor-added: a client that has written its first query.
  pure def asking(s: State): State = s.withQuery().withConnection()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:35
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:37-62
  action query: bool = all {
    state.waiting.length() < MAX_WAITING,
    state' = withQuery(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:48-54
  action connected: bool = all {
    state.phase == Connecting,
    state' = withConnection(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:46-47
  action connectFails: bool = all {
    state.phase == Connecting,
    state' = withConnectFailure(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:65-82
  action receive: bool = {
    nondet pieces = 1.to(MAX_CHUNK).oneOf()
    all {
      not(Set(Idle, Connecting).contains(state.phase)),
      state' = withData(state, pieces),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:76-80
  action receiveDuringAnswer: bool = all {
    not(Set(Idle, Connecting).contains(state.phase)),
    state' = withOvertakenRest(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:97
  action receiveUnreadable: bool = all {
    not(Set(Idle, Connecting).contains(state.phase)),
    keptPieces(state) <= PREFIX_PIECES,
    state' = failed(state, Unreadable),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:76-77
  action receiveUnreadableResumed: bool = all {
    not(Set(Idle, Connecting).contains(state.phase)),
    keptPieces(state) <= PREFIX_PIECES,
    state' = resumed(state, Unreadable),
  }

  // fraktor-added: data that comes without a connection has no case in the original, so nothing happens.
  action receiveLate: bool = all {
    Set(Idle, Connecting).contains(state.phase),
    state' = quiet(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:63-64
  action writeFails: bool = all {
    not(Set(Idle, Connecting).contains(state.phase)),
    state' = failed(state, WriteFailed),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:63-64
  action writeFailsResumed: bool = all {
    not(Set(Idle, Connecting).contains(state.phase)),
    state' = resumed(state, WriteFailed),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:83-85
  action peerCloses: bool = all {
    not(Set(Idle, Connecting).contains(state.phase)),
    state' = withClose(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:86-87
  action connectionTerminates: bool = all {
    not(Set(Idle, Connecting).contains(state.phase)),
    state' = failed(state, Terminated),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    query,
    connected,
    connectFails,
    receive,
    receiveDuringAnswer,
    receiveUnreadable,
    receiveUnreadableResumed,
    receiveLate,
    writeFails,
    writeFailsResumed,
    peerCloses,
    connectionTerminates,
  }

  // fraktor-added: negative control, a second query asks for a second connection.
  action mutantEachQueryConnects: bool = state' = { ...initial.withQuery().withQuery(), connects: true }

  // fraktor-added: negative control, the queries that wait are lost with the attempt to connect.
  action mutantFailureForgetsQueries: bool =
    state' = { ...initial.withQuery().withConnectFailure(), phase: Idle, waiting: [], connects: false }

  // fraktor-added: negative control, a response is answered before its second half has come.
  action mutantHalfIsAnswered: bool = state' = { ...initial.asking().withData(3), answers: [answerTo(0)] }

  // fraktor-added: negative control, the data after a response is dropped.
  action mutantRestIsDropped: bool = state' = { ...initial.asking().withData(MAX_CHUNK), answers: [answerTo(0)] }

  // fraktor-added: negative control, the rest of a chunk comes before a chunk that is already in the mailbox.
  action mutantRestComesFirst: bool =
    state' = { ...initial.asking().withOvertakenRest(), answers: [answerTo(0), answerTo(1), answerTo(2)] }

  // fraktor-added: negative control, a response with an error code is answered with its records.
  action mutantErrorKeepsRecords: bool =
    state' = { ...initial.asking().withData(MAX_CHUNK), answers: [answerTo(0), { id: 1, found: true }] }

  // fraktor-added: negative control, the kept data goes over to the next connection.
  action mutantCloseKeepsData: bool = {
    pure val again = initial.asking().withData(1).withClose().withQuery().withConnection()
    state' = withPieces(again, 1, 3)
  }

  // fraktor-added: negative control, the client goes on writing to a closed connection.
  action mutantCloseIsIgnored: bool = state' = initial.asking().withQuery()

  // fraktor-added: negative control, a connection that just terminates is taken for a closed one.
  action mutantTerminationIsAClose: bool = state' = initial.asking().withClose()

  // fraktor-added: negative control, a response code without a name is taken for an error of the name server.
  action mutantUnknownCodeIsAnswered: bool =
    state' = { ...initial.asking().withData(MAX_CHUNK), answers: [{ id: 0, found: false }, answerTo(1)] }

  // fraktor-added: negative control, a response that cannot be read takes the pieces before it along.
  action mutantResumeForgetsData: bool = state' = withPieces(initial.asking().withData(1).resumed(Unreadable), 0, 3)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:37-57
  val queriesWaitForTheConnection: bool = state.phase == Connecting iff state.waiting.length() > 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:73-81
  val lessThanOneResponseIsKept: bool = 0 <= keptPieces(state) and keptPieces(state) < RESPONSE_PIECES

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:39-43
  val oneAttemptAtATime: bool = state.connects implies state.phase == Connecting

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:51-62
  val onlyAConnectionIsWrittenTo: bool = and {
    state.writes.length() > 0 implies not(Set(Idle, Connecting).contains(state.phase)),
    state.registers implies state.writes.length() > 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:112-118
  val aFailureGivesNoAnswer: bool = state.failure == NoFailure or state.answers.length() == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:35-88
  val invariant: bool = and {
    queriesWaitForTheConnection,
    lessThanOneResponseIsKept,
    oneAttemptAtATime,
    onlyAConnectionIsWrittenTo,
    aFailureGivesNoAnswer,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/TcpDnsClientSpec.scala:68-92
  run reconnectsAfterACloseTest = init
    .then(query).expect(state.connects and invariant)
    .then(connected).expect(state.registers and state.writes == [0] and invariant)
    .then(state' = state.withData(4)).expect(state.answers == [answerTo(0)] and invariant)
    .then(peerCloses).expect(state.phase == Idle and state.failure == NoFailure and invariant)
    .then(query).expect(state.connects and state.writes == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/TcpDnsClientSpec.scala:94-113
  run fragmentedResponseIsAnsweredOnceTest = init
    .then(query).then(connected)
    .then(state' = state.withData(3)).expect(state.answers == [] and invariant)
    .then(state' = state.withData(1)).expect(state.answers == [answerTo(0)] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/TcpDnsClientSpec.scala:115-139
  run mergedResponsesAreAnsweredInTurnTest = init
    .then(query).then(query).expect(not(state.connects) and state.waiting == [0, 1] and invariant)
    .then(connected).expect(state.writes == [0, 1] and invariant)
    .then(state' = state.withData(3)).expect(state.answers == [] and invariant)
    .then(state' = state.withData(5)).expect(state.answers == [answerTo(0), answerTo(1)] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/dns/internal/TcpDnsClientSpec.scala:141-158
  run terminatedConnectionFailsTheClientTest = init
    .then(query).then(connected)
    .then(connectionTerminates).expect(state.failure == Terminated and state.phase == Idle and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:46-47
  run failedAttemptKeepsTheQueriesTest = init
    .then(query).then(query)
    .then(connectFails).expect(state.failure == ConnectFailed and state.connects and invariant)
    .then(connected).expect(state.writes == [0, 1] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:76-80
  run chunkInTheMailboxOvertakesTheRestTest = init
    .then(query).then(connected).then(receiveDuringAnswer)
    .expect(state.answers == [answerTo(0), answerTo(2), answerTo(1)] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/dns/internal/TcpDnsClient.scala:76-77
  run resumedClientKeepsTheDataBeforeTheFailureTest = init
    .then(query).then(connected)
    .then(state' = state.withData(1)).expect(state.answers == [] and invariant)
    .then(receiveUnreadableResumed)
    .expect(state.failure == Unreadable and state.answers == [] and keptPieces(state) == 1 and invariant)
    .then(writeFailsResumed).expect(state.failure == WriteFailed and keptPieces(state) == 1 and invariant)
    .then(state' = state.withData(3)).expect(state.answers == [answerTo(0)] and invariant)

  // fraktor-added: the negative control asks for a connection that Pekko does not ask for.
  run mutantEachQueryConnectsTest = init.then(mutantEachQueryConnects)
    .expect(state.connects != initial.withQuery().withQuery().connects)

  // fraktor-added: the negative control does not connect again.
  run mutantFailureForgetsQueriesTest = init.then(mutantFailureForgetsQueries)
    .expect(state.connects != initial.withQuery().withConnectFailure().connects)

  // fraktor-added: the negative control answers too early.
  run mutantHalfIsAnsweredTest = init.then(mutantHalfIsAnswered)
    .expect(state.answers != initial.asking().withData(3).answers)

  // fraktor-added: the negative control leaves out an answer.
  run mutantRestIsDroppedTest = init.then(mutantRestIsDropped)
    .expect(state.answers != initial.asking().withData(MAX_CHUNK).answers)

  // fraktor-added: the negative control answers in another order.
  run mutantRestComesFirstTest = init.then(mutantRestComesFirst)
    .expect(state.answers != initial.asking().withOvertakenRest().answers)

  // fraktor-added: the negative control answers with records that Pekko leaves out.
  run mutantErrorKeepsRecordsTest = init.then(mutantErrorKeepsRecords)
    .expect(state.answers != initial.asking().withData(MAX_CHUNK).answers)

  // fraktor-added: the negative control answers too early.
  run mutantCloseKeepsDataTest = init.then(mutantCloseKeepsData)
    .expect(state.answers != initial.asking().withData(1).withClose().withQuery().withConnection().withData(3).answers)

  // fraktor-added: the negative control writes to a closed connection.
  run mutantCloseIsIgnoredTest = init.then(mutantCloseIsIgnored)
    .expect(state.writes != initial.asking().withClose().withQuery().writes)

  // fraktor-added: the negative control does not fail.
  run mutantTerminationIsACloseTest = init.then(mutantTerminationIsAClose)
    .expect(state.failure != initial.asking().failed(Terminated).failure)

  // fraktor-added: the negative control does not fail.
  run mutantUnknownCodeIsAnsweredTest = init.then(mutantUnknownCodeIsAnswered)
    .expect(state.failure != initial.asking().failed(Unreadable).failure)

  // fraktor-added: the negative control leaves out an answer.
  run mutantResumeForgetsDataTest = init.then(mutantResumeForgetsData)
    .expect(state.answers != initial.asking().withData(1).resumed(Unreadable).withData(3).answers)
}
