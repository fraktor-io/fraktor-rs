// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The faults that a multi-node test puts on a connection, as both ends see them. The node `a` gets the
// commands about the node `b`: it throttles or drops what it sends or receives. Either node closes or
// resets the connection.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:255-283
// impl: remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:59-691
// spec: remote/src/test/scala/org/apache/pekko/remote/classic/transport/ThrottleModeSpec.scala:28-124
// spec: remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/testconductor/TestConductorSpec.scala:66-119
// Differences: none.
//
// One unit of time is 100 ms and one token is 100 bytes, at the one rate of the model. A write that
// the throttle refuses is tried again, as the endpoint writer above the transport does.
//
// Left out: a new inbound connection from a node that is dropped, which Pekko ends at once, and
// `TestConductor.disconnect` and `abort`, which a Pekko client ignores (Player.scala:284-286). A test
// closes or resets a connection at the network itself.
module remote_testconductor_fault_injection_contract {
  // fraktor-added: the two nodes of the connection.
  pure val NODES = Set("a", "b")

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:270
  pure val CAPACITY = 10

  // The clock of a node is far beyond the time 0 at which a bucket starts.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:272
  pure val START = 20

  // A small payload, a large one, and one above the capacity.
  // fraktor-added: the payloads in tokens.
  pure val PAYLOADS = Set(3, 8, 12)

  // fraktor-added: the directions of a command.
  pure val DIRECTIONS = Set(Send, Receive, Both)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:118-175
  type Mode = Unthrottled | Blackhole | TokenBucket({ last: int, available: int })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:63-103
  type Direction = Send | Receive | Both

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Tcp.scala:570-603
  type End = Open | Closed | Aborted | PeerClosed | ErrorClosed

  // Also lines 458-471, 663 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:289
  type State = {
    now: int,
    connected: bool,
    // The last command to `a`.
    ruleMode: Mode,
    ruleDirection: Direction,
    // What `a` does with its writes, and with what it receives.
    outbound: Mode,
    inbound: Mode,
    // The write of `a` that was refused, or 0.
    refused: int,
    // The payloads that `a` holds back in their order, or 0, and when the first one is due.
    first: int,
    second: int,
    due: int,
    // The tokens that the last step has delivered to each node.
    heardByA: int,
    heardByB: int,
    // How the last step has ended the connection for each node.
    endOfA: End,
    endOfB: End,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the smaller number.
  pure def min(x: int, y: int): int = if (x < y) x else y

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:63-103
  pure def includes(direction: Direction, other: Direction): bool = direction == Both or direction == other

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:269-273
  pure def bucketSince(last: int): Mode = TokenBucket({ last: last, available: 0 })

  // Also lines 156, 168 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:127-140
  pure def consume(mode: Mode, now: int, tokens: int): { mode: Mode, admitted: bool } =
    match mode {
      | Unthrottled => { mode: mode, admitted: true }
      | Blackhole => { mode: mode, admitted: false }
      | TokenBucket(b) => {
          val generated = now - b.last
          val loan = tokens > CAPACITY and b.available > 0
          if (loan or min(b.available + generated, CAPACITY) >= tokens)
            { mode: TokenBucket({ last: now, available: min(b.available - tokens + generated, CAPACITY) }), admitted: true }
          else { mode: mode, admitted: false }
        }
    }

  // The tokens that are left do not count.
  // Also lines 157, 169 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:142-145
  pure def dueAt(mode: Mode, now: int, tokens: int): int =
    match mode {
      | Unthrottled => now
      | Blackhole => now
      | TokenBucket(b) => {
          val needed = (if (tokens > CAPACITY) 1 else tokens) - (now - b.last)
          if (needed > 0) now + needed else now
        }
    }

  // The payload that is due goes on whether or not there are tokens for it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:551-560
  pure def dequeue(s: State): State =
    if (s.first == 0 or s.due > s.now) s
    else {
      val mode = consume(s.inbound, s.now, s.first).mode
      { ...s, inbound: mode, first: s.second, second: 0, due: dueAt(mode, s.now, s.second), heardByA: s.heardByA + s.first }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:539-546
  pure def receiveWith(s: State, mode: Mode): State =
    if (mode == Blackhole) { ...s, inbound: mode, first: 0, second: 0 }
    else dequeue(dequeue({ ...s, inbound: mode, due: dueAt(mode, s.now, s.first) }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:591-609
  pure def heardIn(s: State, tokens: int): State =
    if (s.inbound == Blackhole) s
    else if (s.first > 0) { ...s, second: tokens }
    else {
      val result = consume(s.inbound, s.now, tokens)
      if (result.admitted) { ...s, inbound: result.mode, heardByA: s.heardByA + tokens }
      else dequeue({ ...s, first: tokens, due: dueAt(s.inbound, s.now, tokens) })
    }

  // Also lines 667-682 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:624-634
  pure def saidIn(s: State, tokens: int): State = {
    val result = consume(s.outbound, s.now, tokens)
    if (s.outbound == Blackhole) { ...s, refused: 0 }
    else if (result.admitted) { ...s, outbound: result.mode, refused: 0, heardByB: s.heardByB + tokens }
    else { ...s, refused: tokens }
  }

  // fraktor-added: the writer tries a refused write again.
  pure def retryIn(s: State): State = if (s.refused == 0) s else saidIn(s, s.refused)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:367-377
  pure def ruledIn(s: State, direction: Direction, mode: Mode): State = {
    val sending = if (includes(direction, Send)) { ...s, outbound: mode } else s
    if (includes(direction, Receive)) receiveWith(sending, mode) else sending
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:313-323
  pure def throttledIn(s: State, direction: Direction, mode: Mode): State = {
    val known = { ...s, ruleMode: mode, ruleDirection: direction }
    if (s.connected) retryIn(ruledIn(known, direction, mode)) else known
  }

  // What a throttle has held back is lost.
  // Also lines 473, 570-571 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:324-337
  pure def endedIn(s: State, a: End, b: End): State =
    { ...s, connected: false, outbound: Unthrottled, inbound: Unthrottled, refused: 0, first: 0, second: 0,
      endOfA: a, endOfB: b }

  // Also lines 346-358 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:305-311
  pure def connectedIn(s: State): State = ruledIn({ ...s, connected: true }, s.ruleDirection, s.ruleMode)

  // fraktor-added: a step shows only its own results.
  pure def quiet(s: State): State = { ...s, heardByA: 0, heardByB: 0, endOfA: Open, endOfB: Open }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:551-560
  pure def laterIn(s: State): State = retryIn(dequeue(dequeue({ ...s, now: s.now + 1 })))

  // Also line 363 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:289
  pure def startingAt(now: int): State = {
    now: now, connected: true, ruleMode: Unthrottled, ruleDirection: Both, outbound: Unthrottled,
    inbound: Unthrottled, refused: 0, first: 0, second: 0, due: 0, heardByA: 0, heardByB: 0,
    endOfA: Open, endOfB: Open,
  }

  // Also line 363 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:289
  action init: bool = state' = startingAt(START)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:667-682
  action say: bool = {
    nondet tokens = PAYLOADS.oneOf()
    all { state.connected, state.refused == 0, state' = saidIn(quiet(state), tokens) }
  }

  // The model sends no third payload while two wait.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:591-609
  action hear: bool = {
    nondet tokens = PAYLOADS.oneOf()
    all { state.connected, state.second == 0, state' = heardIn(quiet(state), tokens) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:255-275
  action throttle: bool = {
    nondet direction = DIRECTIONS.oneOf()
    state' = throttledIn(quiet(state), direction, bucketSince(0))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:154-155
  action blackhole: bool = {
    nondet direction = DIRECTIONS.oneOf()
    state' = throttledIn(quiet(state), direction, Blackhole)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:183-184
  action passThrough: bool = {
    nondet direction = DIRECTIONS.oneOf()
    state' = throttledIn(quiet(state), direction, Unthrottled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:551-560
  action later: bool = state' = laterIn(quiet(state))

  // Also lines 341-343 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:300-302
  action disconnect: bool = {
    nondet node = NODES.oneOf()
    all {
      state.connected,
      state' = if (node == "a") endedIn(quiet(state), Closed, PeerClosed) else endedIn(quiet(state), PeerClosed, Closed),
    }
  }

  // Also lines 317-319 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:304-305
  action abort: bool = {
    nondet node = NODES.oneOf()
    all {
      state.connected,
      state' = if (node == "a") endedIn(quiet(state), Aborted, ErrorClosed) else endedIn(quiet(state), ErrorClosed, Aborted),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:305-311
  action connect: bool = all { not(state.connected), state' = connectedIn(quiet(state)) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { say, hear, throttle, blackhole, passThrough, later, disconnect, abort, connect }

  // fraktor-added: next-state relation of a connection that is throttled and does not end.
  action throttledStep: bool = any { say, hear, throttle, passThrough, later }

  // fraktor-added: negative control, a command for one direction that rules both.
  action mutantBothDirections: bool = {
    nondet direction = DIRECTIONS.oneOf()
    state' = throttledIn(quiet(state), Both, Blackhole)
  }

  // fraktor-added: next-state relation with `mutantBothDirections`.
  action mutantBothDirectionsStep: bool = any { say, hear, mutantBothDirections }

  // fraktor-added: negative control, a dropped write that is refused.
  action mutantDropRefuses: bool = {
    nondet tokens = PAYLOADS.oneOf()
    val after = saidIn(quiet(state), tokens)
    all {
      state.connected, state.refused == 0,
      state' = if (state.outbound == Blackhole) { ...after, refused: tokens } else after,
    }
  }

  // fraktor-added: next-state relation with `mutantDropRefuses`.
  action mutantDropRefusesStep: bool = any { mutantDropRefuses, blackhole }

  // fraktor-added: negative control, a payload above the capacity that gets no loan.
  action mutantNoLoan: bool = {
    nondet tokens = PAYLOADS.oneOf()
    val before = quiet(state)
    all {
      state.connected, state.refused == 0,
      state' = if (tokens > CAPACITY and state.outbound != Unthrottled) { ...before, refused: tokens }
        else saidIn(before, tokens),
    }
  }

  // fraktor-added: next-state relation with `mutantNoLoan`.
  action mutantNoLoanStep: bool = any { mutantNoLoan, throttle }

  // fraktor-added: negative control, a payload that overtakes the one that waits.
  action mutantOvertakes: bool = {
    nondet tokens = PAYLOADS.oneOf()
    val before = quiet(state)
    all {
      state.connected, state.second == 0,
      state' = if (state.first > 0) { ...before, heardByA: tokens } else heardIn(before, tokens),
    }
  }

  // fraktor-added: next-state relation with `mutantOvertakes`.
  action mutantOvertakesStep: bool = any { mutantOvertakes, throttle }

  // fraktor-added: negative control, a node that goes on holding back what waits.
  action mutantKeepsWaiting: bool = {
    nondet direction = DIRECTIONS.oneOf()
    state' = { ...throttledIn(quiet(state), direction, Unthrottled), heardByA: 0 }
  }

  // fraktor-added: next-state relation with `mutantKeepsWaiting`.
  action mutantKeepsWaitingStep: bool = any { hear, throttle, mutantKeepsWaiting }

  // fraktor-added: negative control, a reset that the other node takes for a normal end.
  action mutantAbortIsGraceful: bool = {
    nondet node = NODES.oneOf()
    all {
      state.connected,
      state' = if (node == "a") endedIn(quiet(state), Aborted, PeerClosed) else endedIn(quiet(state), PeerClosed, Aborted),
    }
  }

  // fraktor-added: next-state relation with `mutantAbortIsGraceful`.
  action mutantAbortIsGracefulStep: bool = any { say, connect, mutantAbortIsGraceful }

  // fraktor-added: negative control, a new connection that forgets the last command.
  action mutantForgetsRule: bool = all {
    not(state.connected),
    state' = { ...quiet(state), connected: true },
  }

  // fraktor-added: next-state relation with `mutantForgetsRule`.
  action mutantForgetsRuleStep: bool = any { say, hear, blackhole, disconnect, mutantForgetsRule }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:127-140
  val bucketsHoldTheCapacity: bool = Set(state.outbound, state.inbound).forall(mode =>
    match mode {
      | Unthrottled => true
      | Blackhole => true
      | TokenBucket(b) => b.available <= CAPACITY and b.last <= state.now
    })

  // Also lines 591-609 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:541
  val onlyBucketsHoldBack: bool =
    state.first > 0 implies state.inbound != Unthrottled and state.inbound != Blackhole

  // Also line 606 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:555
  val payloadsWaitInOrder: bool = state.second > 0 implies state.first > 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:670-680
  val onlyBucketsRefuse: bool =
    state.refused > 0 implies state.outbound != Unthrottled and state.outbound != Blackhole

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:300-319
  val endsMatch: bool = and {
    state.endOfA == Closed iff state.endOfB == PeerClosed,
    state.endOfB == Closed iff state.endOfA == PeerClosed,
    state.endOfA == Aborted iff state.endOfB == ErrorClosed,
    state.endOfB == Aborted iff state.endOfA == ErrorClosed,
  }

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    bucketsHoldTheCapacity,
    onlyBucketsHoldBack,
    payloadsWaitInOrder,
    onlyBucketsRefuse,
    endsMatch,
  }

  // The numbers of Pekko, divided by 10.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/classic/transport/ThrottleModeSpec.scala:99-120
  run oversizedPayloadIsLoanedTest = {
    val first = TokenBucket({ last: 0, available: 2 })
    val second = consume(first, 5, 11)
    val third = consume(second.mode, 10, 2)
    val fourth = consume(third.mode, 15, 2)
    init.expect(and {
      consume(first, 0, 3) == { mode: first, admitted: false },
      second == { mode: TokenBucket({ last: 5, available: -4 }), admitted: true },
      third == { mode: second.mode, admitted: false },
      fourth == { mode: TokenBucket({ last: 15, available: 4 }), admitted: true },
    })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/classic/transport/ThrottleModeSpec.scala:77-97
  run replenishAndConsumeTest = {
    val first = consume(TokenBucket({ last: 0, available: 2 }), 0, 1)
    val second = consume(first.mode, 5, 6)
    val third = consume(second.mode, 10, 4)
    init.expect(and {
      first == { mode: TokenBucket({ last: 0, available: 1 }), admitted: true },
      second == { mode: TokenBucket({ last: 5, available: 0 }), admitted: true },
      third == { mode: TokenBucket({ last: 10, available: 1 }), admitted: true },
      consume(third.mode, 15, 7) == { mode: third.mode, admitted: false },
    })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/testconductor/TestConductorSpec.scala:75-88
  run throttledSendTest = init
    .then(state' = throttledIn(quiet(state), Send, bucketSince(0)))
    .then(state' = saidIn(quiet(state), 8))
    .expect(state.heardByB == 8 and invariant)
    .then(state' = saidIn(quiet(state), 8))
    .expect(state.heardByB == 8 and invariant)
    .then(state' = saidIn(quiet(state), 3))
    .expect(state.refused == 3 and state.heardByB == 0 and invariant)
    .then(state' = laterIn(quiet(state)))
    .expect(state.refused == 0 and state.heardByB == 3 and invariant)

  // A command for one direction leaves the other one as it is.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/testconductor/TestConductorSpec.scala:92-116
  run throttledReceiveTest = init
    .then(state' = throttledIn(quiet(state), Receive, bucketSince(0)))
    .then(state' = heardIn(quiet(state), 8))
    .then(state' = heardIn(quiet(state), 8))
    .then(state' = heardIn(quiet(state), 8))
    .expect(state.first == 8 and state.heardByA == 0 and invariant)
    .then(state' = throttledIn(quiet(state), Send, Unthrottled))
    .expect(state.first == 8 and invariant)
    .then(state' = throttledIn(quiet(state), Receive, Unthrottled))
    .expect(state.first == 0 and state.heardByA == 8 and invariant)

  // Also lines 346-358 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:305-311
  run newConnectionIsRuledTest = init
    .then(state' = throttledIn(quiet(state), Send, Blackhole))
    .then(state' = endedIn(quiet(state), PeerClosed, Closed))
    .expect(state.endOfA == PeerClosed and invariant)
    .then(state' = connectedIn(quiet(state)))
    .then(state' = saidIn(quiet(state), 3))
    .expect(state.refused == 0 and state.heardByB == 0 and invariant)
}
