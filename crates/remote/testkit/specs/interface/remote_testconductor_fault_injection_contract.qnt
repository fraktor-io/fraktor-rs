// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The faults that a multi-node test puts on a connection, as both ends see them. The node `a` gets the
// commands about the node `b`: it throttles or drops what it sends or receives. Either node closes or
// resets the connection, and `a` can end its output alone: what waits goes on first.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:255-283
// impl: remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:59-691
// impl: actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:125-345
// spec: remote/src/test/scala/org/apache/pekko/remote/classic/transport/ThrottleModeSpec.scala:28-124
// spec: remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/testconductor/TestConductorSpec.scala:66-119
// Differences: none.
//
// One unit of time is 100 ms and one token is 100 bytes, at the one rate of the model. A write that
// the throttle refuses is tried again, as the endpoint writer above the transport does.
//
// Left out: `TestConductor.disconnect` and `abort`, which a Pekko client ignores (Player.scala:284-286).
// A test closes or resets a connection at the network itself. A close of `b` while a write of `a` waits is
// left out as well.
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

  // The state has the numbers of a bucket next to its mode.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:118-175
  type Mode = Unthrottled | Blackhole | TokenBucket

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:63-103
  type Direction = Send | Receive | Both

  // `Waiting`: `b` has connected, but `a` does not have the connection yet (`WaitMode`,
  // ThrottlerTransportAdapter.scala:433-435). `Closing`: `a` closes, but its write waits. `HalfClosed`: `a` has ended its output.
  // `Draining`: `b` has closed as well, but `a` has not read everything.
  // Also lines 150-158 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:125-148
  type Phase = Waiting | Connected | Closing | HalfClosed | Draining | Over

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Tcp.scala:570-603
  type End = Open | Closed | ConfirmedClosed | Aborted | PeerClosed | ErrorClosed

  // Also lines 458-471, 663 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:289
  type State = {
    now: int,
    phase: Phase,
    // The last command to `a`.
    ruleMode: Mode,
    ruleDirection: Direction,
    // What `a` does with its writes: the mode, the time of the last write, and the tokens after it.
    outMode: Mode,
    outLast: int,
    outAvailable: int,
    // What `a` does with what it receives.
    inMode: Mode,
    inLast: int,
    inAvailable: int,
    // The write of `a` that was refused, or 0.
    refused: int,
    // The payloads that `a` holds back in their order, or 0, and when the first one is due.
    first: int,
    second: int,
    due: int,
    // Whether a read of `a` waits, and the payload that no read has taken, or 0.
    reading: bool,
    unread: int,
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

  // Also lines 156, 168 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:127-130
  pure def admits(mode: Mode, last: int, available: int, now: int, tokens: int): bool =
    mode == Unthrottled or (mode == TokenBucket and
      ((tokens > CAPACITY and available > 0) or min(available + now - last, CAPACITY) >= tokens))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:135-137
  pure def left(last: int, available: int, now: int, tokens: int): int = min(available - tokens + now - last, CAPACITY)

  // The tokens that are left do not count.
  // Also lines 157, 169 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:142-145
  pure def dueAt(mode: Mode, last: int, now: int, tokens: int): int = {
    val free = if (tokens > CAPACITY) last + 1 else last + tokens
    if (mode == TokenBucket and free > now) free else now
  }

  // What is due goes to `a`, whether or not there are tokens for it. A refused write goes on when there are.
  // The end of the output waits for that write. A connection that `a` does not have yet delivers nothing.
  // Also lines 591-609, 667-682 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:551-560
  pure def settled(s: State): State = {
    val one = s.phase != Waiting and s.first > 0 and s.due <= s.now
    val pays = one and s.inMode == TokenBucket and admits(s.inMode, s.inLast, s.inAvailable, s.now, s.first)
    val oneLast = if (pays) s.now else s.inLast
    val oneLeft = if (pays) left(s.inLast, s.inAvailable, s.now, s.first) else s.inAvailable
    val nextDue = if (one) dueAt(s.inMode, oneLast, s.now, s.second) else s.due
    val two = one and s.second > 0 and nextDue <= s.now
    val paysTwo = two and s.inMode == TokenBucket and admits(s.inMode, oneLast, oneLeft, s.now, s.second)
    val arrived = (if (one) s.first else 0) + (if (two) s.second else 0)
    val goes = s.refused > 0 and (s.outMode == Blackhole or admits(s.outMode, s.outLast, s.outAvailable, s.now, s.refused))
    val paysOut = goes and s.outMode == TokenBucket
    val ends = goes and s.phase == Closing
    {
      now: s.now,
      phase: if (ends) HalfClosed else s.phase,
      ruleMode: s.ruleMode,
      ruleDirection: s.ruleDirection,
      outMode: s.outMode,
      outLast: if (paysOut) s.now else s.outLast,
      outAvailable: if (paysOut) left(s.outLast, s.outAvailable, s.now, s.refused) else s.outAvailable,
      inMode: s.inMode,
      inLast: if (paysTwo) s.now else oneLast,
      inAvailable: if (paysTwo) left(oneLast, oneLeft, s.now, s.second) else oneLeft,
      refused: if (goes) 0 else s.refused,
      first: if (two) 0 else if (one) s.second else s.first,
      second: if (one) 0 else s.second,
      due: nextDue,
      reading: s.reading and (s.phase == Connected or arrived == 0),
      unread: if (s.reading) s.unread else s.unread + arrived,
      heardByA: if (s.reading) arrived else 0,
      heardByB: if (goes and s.outMode != Blackhole) s.refused else 0,
      endOfA: Open,
      endOfB: if (ends) PeerClosed else Open,
    }
  }

  // `a` gets a connection that waits with the first command for what it receives, and the first payload does
  // not wait for tokens. If the command drops, the connection ends instead.
  // Also lines 367-377, 499-525, 539-560 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:313-323
  pure def ruled(s: State, direction: Direction, mode: Mode): State = {
    val waits = s.phase == Waiting
    val alive = waits or s.phase == Connected or s.phase == Closing or s.phase == HalfClosed
    val sends = alive and includes(direction, Send)
    val receives = alive and includes(direction, Receive)
    val drops = receives and mode == Blackhole
    val changed = {
      ...s,
      phase: if (waits and receives) Connected else s.phase,
      ruleMode: mode,
      ruleDirection: direction,
      outMode: if (sends) mode else s.outMode,
      outLast: if (sends) 0 else s.outLast,
      outAvailable: if (sends) 0 else s.outAvailable,
      inMode: if (receives) mode else s.inMode,
      inLast: if (receives) 0 else s.inLast,
      inAvailable: if (receives) 0 else s.inAvailable,
      first: if (drops) 0 else s.first,
      second: if (drops) 0 else s.second,
      due: if (waits) s.now else if (receives) dueAt(mode, 0, s.now, s.first) else s.due,
    }
    if (waits and drops) endedIn(changed, Over, Open, PeerClosed) else settled(changed)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:667-682
  pure def saidIn(s: State, tokens: int): State = {
    val changed = { ...s, refused: tokens }
    settled(changed)
  }

  // A payload that finds tokens is due at once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:591-609
  pure def heardIn(s: State, tokens: int): State = {
    val drops = s.inMode == Blackhole
    val waits = s.first > 0
    val free = admits(s.inMode, s.inLast, s.inAvailable, s.now, tokens)
    val changed = {
      ...s,
      first: if (waits or drops) s.first else tokens,
      second: if (waits and not(drops)) tokens else s.second,
      due: if (waits or drops) s.due else if (free) s.now else dueAt(s.inMode, s.inLast, s.now, tokens),
    }
    settled(changed)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:551-560
  pure def laterIn(s: State): State = {
    val changed = { ...s, now: s.now + 1 }
    settled(changed)
  }

  // What a throttle has held back is lost.
  // Also lines 473, 570-571 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:324-337
  pure def endedIn(s: State, phase: Phase, a: End, b: End): State = {
    ...s, phase: phase, refused: 0, first: 0, second: 0, unread: if (phase == Draining) s.unread else 0,
    heardByA: 0, heardByB: 0, endOfA: a, endOfB: b,
  }

  // A write that waits goes on before the output ends.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:326-338
  pure def confirmedCloseIn(s: State): State = {
    val waits = s.refused > 0
    {
      ...s, phase: if (waits) Closing else HalfClosed,
      heardByA: 0, heardByB: 0, endOfA: Open, endOfB: if (waits) Open else PeerClosed,
    }
  }

  // The end of `b` confirms the close of `a`, once `a` has read everything.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:297-303
  pure def peerEndedIn(s: State): State =
    if (s.reading) endedIn(s, Over, ConfirmedClosed, Closed) else endedIn(s, Draining, Open, Closed)

  // Also lines 159-162 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:297-303
  pure def readIn(s: State): State = {
    val confirmed = s.unread == 0 and s.phase == Draining
    {
      ...s, phase: if (confirmed) Over else s.phase, reading: s.unread == 0 and not(confirmed), unread: 0,
      heardByA: s.unread, heardByB: 0, endOfA: if (confirmed) ConfirmedClosed else Open, endOfB: Open,
    }
  }

  // Also line 363 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:289
  pure def startingAt(now: int): State = {
    now: now, phase: Connected, ruleMode: Unthrottled, ruleDirection: Both, outMode: Unthrottled, outLast: 0,
    outAvailable: 0, inMode: Unthrottled, inLast: 0, inAvailable: 0, refused: 0, first: 0, second: 0, due: 0,
    reading: true, unread: 0, heardByA: 0, heardByB: 0, endOfA: Open, endOfB: Open,
  }

  // Also lines 346-358 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:305-311
  pure def connectedIn(s: State): State = {
    val changed = startingAt(s.now)
    ruled(changed, s.ruleDirection, s.ruleMode)
  }

  // The connection of `b` is there before `a` knows who connects. Then the last command to `a` decides: a
  // command for what `a` sends alone tells the connection nothing, so it waits for the next one.
  // Also lines 298-303, 339-342, 360-377, 489-494 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:499-515
  pure def peerConnectedIn(s: State): State = {
    val changed = { ...startingAt(s.now), phase: Waiting }
    ruled(changed, s.ruleDirection, s.ruleMode)
  }

  // Also line 363 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:289
  action init: bool = state' = startingAt(START)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:667-682
  action say: bool = {
    nondet tokens = PAYLOADS.oneOf()
    all { state.phase == Connected, state.refused == 0, state' = saidIn(state, tokens) }
  }

  // The model sends no third payload while two wait, and one at a time to a node that closes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:591-609
  action hear: bool = {
    nondet tokens = PAYLOADS.oneOf()
    all {
      state.phase == Waiting or state.phase == Connected or ((state.phase == Closing or state.phase == HalfClosed) and state.first == 0),
      state.second == 0,
      state.unread == 0,
      state' = heardIn(state, tokens),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:255-275
  action throttle: bool = {
    nondet direction = DIRECTIONS.oneOf()
    state' = ruled(state, direction, TokenBucket)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:154-155
  action blackhole: bool = {
    nondet direction = DIRECTIONS.oneOf()
    state' = ruled(state, direction, Blackhole)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:183-184
  action passThrough: bool = {
    nondet direction = DIRECTIONS.oneOf()
    state' = ruled(state, direction, Unthrottled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:551-560
  action later: bool = state' = laterIn(state)

  // `a` ends its output, and from now on asks for each read. The model leaves out input that a throttle holds back.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:326-338
  action confirmedClose: bool = all { state.phase == Connected, state.first == 0, state' = confirmedCloseIn(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:297-303
  action read: bool = all {
    state.phase == Closing or state.phase == HalfClosed or state.phase == Draining,
    not(state.reading),
    state' = readIn(state),
  }

  // `b` has read the end of `a` already when it closes a half-closed connection. `a` hears nothing of a
  // connection that waits (ThrottlerTransportAdapter.scala:324-330,570-571).
  // Also lines 339-343 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:300-303
  action disconnect: bool = {
    nondet node = NODES.oneOf()
    all {
      state.phase == Waiting or state.phase == Connected or state.phase == HalfClosed,
      state' =
        if (state.phase == Waiting) endedIn(state, Over, Open, if (node == "a") PeerClosed else Closed)
        else if (state.phase == Connected and node == "a") endedIn(state, Over, Closed, PeerClosed)
        else if (state.phase == Connected) endedIn(state, Over, PeerClosed, Closed)
        else if (node == "a") endedIn(state, Over, Closed, Open)
        else peerEndedIn(state),
    }
  }

  // A reset waits for nothing. `a` hears nothing of a connection that waits
  // (ThrottlerTransportAdapter.scala:331-337,570-574).
  // Also lines 147, 317-319 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:304-305
  action abort: bool = {
    nondet node = NODES.oneOf()
    all {
      state.phase == Waiting or state.phase == Connected or state.phase == Closing or state.phase == HalfClosed,
      state' =
        if (state.phase == Waiting) endedIn(state, Over, Open, if (node == "a") ErrorClosed else Aborted)
        else if (node == "a") endedIn(state, Over, Aborted, ErrorClosed) else endedIn(state, Over, ErrorClosed, Aborted),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:305-311
  action connect: bool = all { state.phase == Over, state' = connectedIn(state) }

  // `b` connects to `a`.
  // Also lines 339-342, 360-377 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:499-515
  action peerConnects: bool = all { state.phase == Over, state' = peerConnectedIn(state) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    say, hear, throttle, blackhole, passThrough, later, confirmedClose, read, disconnect, abort,
    any { connect, peerConnects },
  }

  // fraktor-added: next-state relation of a connection that is throttled and does not end.
  action throttledStep: bool = any { say, hear, throttle, passThrough, later }

  // fraktor-added: next-state relation of a connection whose ends close one after the other.
  action halfCloseStep: bool = any { hear, confirmedClose, read, disconnect, connect }

  // fraktor-added: next-state relation of a node that closes while its write waits.
  action pendingWriteStep: bool = any {
    say, throttle, passThrough, later, all { state.refused > 0, confirmedClose },
  }

  // `b` writes only on a connection that waits, so what a command delivers has waited for `a`.
  // fraktor-added: next-state relation of a node that connects to one which takes it, drops it, or lets it wait.
  action peerConnectsStep: bool = any {
    all { state.phase == Waiting, hear }, blackhole, passThrough, any { disconnect, abort }, peerConnects,
  }

  // fraktor-added: negative control, a command for one direction that rules both.
  action mutantBothDirections: bool = {
    nondet direction = DIRECTIONS.oneOf()
    state' = ruled(state, Both, Blackhole)
  }

  // fraktor-added: next-state relation with `mutantBothDirections`.
  action mutantBothDirectionsStep: bool = any { say, hear, mutantBothDirections }

  // fraktor-added: negative control, a dropped write that is refused.
  action mutantDropRefuses: bool = {
    nondet tokens = PAYLOADS.oneOf()
    val after = saidIn(state, tokens)
    all {
      state.phase == Connected, state.refused == 0,
      state' = if (state.outMode == Blackhole) { ...after, refused: tokens } else after,
    }
  }

  // fraktor-added: next-state relation with `mutantDropRefuses`.
  action mutantDropRefusesStep: bool = any { mutantDropRefuses, blackhole }

  // fraktor-added: negative control, a payload above the capacity that gets no loan.
  action mutantNoLoan: bool = {
    nondet tokens = PAYLOADS.oneOf()
    val after = saidIn(state, tokens)
    all {
      state.phase == Connected, state.refused == 0,
      state' = if (tokens > CAPACITY and state.outMode != Unthrottled) { ...state, refused: tokens, heardByB: 0 } else after,
    }
  }

  // fraktor-added: next-state relation with `mutantNoLoan`.
  action mutantNoLoanStep: bool = any { mutantNoLoan, throttle }

  // fraktor-added: negative control, a payload that overtakes the one that waits.
  action mutantOvertakes: bool = {
    nondet tokens = PAYLOADS.oneOf()
    val after = heardIn(state, tokens)
    all {
      state.phase == Connected, state.second == 0,
      state' = if (state.first > 0) { ...state, heardByA: tokens } else after,
    }
  }

  // fraktor-added: next-state relation with `mutantOvertakes`.
  action mutantOvertakesStep: bool = any { mutantOvertakes, throttle }

  // fraktor-added: negative control, a node that goes on holding back what waits.
  action mutantKeepsWaiting: bool = {
    nondet direction = DIRECTIONS.oneOf()
    val after = ruled(state, direction, Unthrottled)
    state' = { ...after, heardByA: 0 }
  }

  // fraktor-added: next-state relation with `mutantKeepsWaiting`.
  action mutantKeepsWaitingStep: bool = any { hear, throttle, mutantKeepsWaiting }

  // fraktor-added: negative control, a reset that the other node takes for a normal end.
  action mutantAbortIsGraceful: bool = {
    nondet node = NODES.oneOf()
    all {
      state.phase == Connected,
      state' = if (node == "a") endedIn(state, Over, Aborted, PeerClosed) else endedIn(state, Over, PeerClosed, Aborted),
    }
  }

  // fraktor-added: next-state relation with `mutantAbortIsGraceful`.
  action mutantAbortIsGracefulStep: bool = any { say, connect, mutantAbortIsGraceful }

  // fraktor-added: negative control, a new connection that forgets the last command.
  action mutantForgetsRule: bool = all { state.phase == Over, state' = startingAt(state.now) }

  // fraktor-added: next-state relation with `mutantForgetsRule`.
  action mutantForgetsRuleStep: bool = any { say, hear, blackhole, disconnect, mutantForgetsRule }

  // fraktor-added: negative control, a node that gets a connection from the node that it drops.
  action mutantAcceptsDropped: bool = all {
    state.phase == Over, includes(state.ruleDirection, Receive), state' = connectedIn(state),
  }

  // fraktor-added: next-state relation with `mutantAcceptsDropped`.
  action mutantAcceptsDroppedStep: bool = any { say, blackhole, disconnect, mutantAcceptsDropped }

  // fraktor-added: negative control, a node that gets a connection which has to wait for a command.
  action mutantSkipsWait: bool = all {
    state.phase == Over, state.ruleDirection == Send, state' = connectedIn(state),
  }

  // fraktor-added: next-state relation with `mutantSkipsWait`.
  action mutantSkipsWaitStep: bool = any {
    hear, throttle, all { includes(state.ruleDirection, Receive), disconnect }, mutantSkipsWait,
  }

  // fraktor-added: negative control, a confirmation that comes before what `a` has not read.
  action mutantLosesUnread: bool = all {
    state.phase == HalfClosed, state' = endedIn(state, Over, ConfirmedClosed, Closed),
  }

  // fraktor-added: next-state relation with `mutantLosesUnread`.
  action mutantLosesUnreadStep: bool = any { hear, confirmedClose, mutantLosesUnread, connect }

  // fraktor-added: negative control, an output that ends before the write that waits.
  action mutantEndsBeforeWrite: bool = all {
    state.phase == Connected, state.first == 0,
    state' = { ...state, phase: HalfClosed, heardByA: 0, heardByB: 0, endOfA: Open, endOfB: PeerClosed },
  }

  // fraktor-added: next-state relation with `mutantEndsBeforeWrite`.
  action mutantEndsBeforeWriteStep: bool = any { say, throttle, mutantEndsBeforeWrite }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:127-140
  val bucketsHoldTheCapacity: bool = and {
    state.outAvailable <= CAPACITY, state.outLast <= state.now,
    state.inAvailable <= CAPACITY, state.inLast <= state.now,
  }

  // Also lines 541, 591-609 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:551-560
  val onlyBucketsHoldBack: bool =
    state.first > 0 implies state.phase == Waiting or (state.inMode == TokenBucket and state.due > state.now)

  // Also lines 499-515 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:360-377
  val waitingIsHidden: bool = state.phase == Waiting implies and {
    state.ruleDirection == Send, state.heardByA == 0, state.heardByB == 0, state.endOfA == Open, state.endOfB == Open,
  }

  // Also line 606 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:555
  val payloadsWaitInOrder: bool = state.second > 0 implies state.first > 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:670-680
  val onlyBucketsRefuse: bool = state.refused > 0 implies state.outMode == TokenBucket

  // Only `a` may hear nothing of a reset, if it has never got the connection.
  // Also lines 317-319 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:304-305
  val resetsMatch: bool = and {
    state.endOfA == Aborted implies state.endOfB == ErrorClosed,
    state.endOfA == ErrorClosed implies state.endOfB == Aborted,
    state.endOfB == ErrorClosed implies state.endOfA == Aborted or state.endOfA == Open,
    state.endOfB == Aborted implies state.endOfA == ErrorClosed or state.endOfA == Open,
  }

  // No node hears of the end of the other one while something is on the way to it.
  // Also lines 297-303 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:125-148
  val endsComeLast: bool = and {
    state.phase == Closing iff (state.refused > 0 and state.phase != Connected),
    state.endOfA == ConfirmedClosed implies state.unread == 0 and state.phase == Over,
    state.unread > 0 implies not(state.reading) and (state.phase == Closing or state.phase == HalfClosed or state.phase == Draining),
  }

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    bucketsHoldTheCapacity,
    onlyBucketsHoldBack,
    waitingIsHidden,
    payloadsWaitInOrder,
    onlyBucketsRefuse,
    resetsMatch,
    endsComeLast,
  }

  // The numbers of Pekko, divided by 10.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/classic/transport/ThrottleModeSpec.scala:99-120
  run oversizedPayloadIsLoanedTest = init.expect(and {
    not(admits(TokenBucket, 0, 2, 0, 3)),
    admits(TokenBucket, 0, 2, 5, 11),
    left(0, 2, 5, 11) == -4,
    not(admits(TokenBucket, 5, -4, 10, 2)),
    admits(TokenBucket, 5, -4, 15, 2),
    left(5, -4, 15, 2) == 4,
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/classic/transport/ThrottleModeSpec.scala:77-97
  run replenishAndConsumeTest = init.expect(and {
    admits(TokenBucket, 0, 2, 0, 1),
    left(0, 2, 0, 1) == 1,
    admits(TokenBucket, 0, 1, 5, 6),
    left(0, 1, 5, 6) == 0,
    admits(TokenBucket, 5, 0, 10, 4),
    left(5, 0, 10, 4) == 1,
    not(admits(TokenBucket, 10, 1, 15, 7)),
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/testconductor/TestConductorSpec.scala:75-88
  run throttledSendTest = init
    .then(state' = ruled(state, Send, TokenBucket))
    .then(state' = saidIn(state, 8))
    .expect(state.heardByB == 8 and invariant)
    .then(state' = saidIn(state, 8))
    .expect(state.heardByB == 8 and invariant)
    .then(state' = saidIn(state, 3))
    .expect(state.refused == 3 and state.heardByB == 0 and invariant)
    .then(state' = laterIn(state))
    .expect(state.refused == 0 and state.heardByB == 3 and invariant)

  // A command for one direction leaves the other one as it is.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote-tests/src/multi-jvm/scala/org/apache/pekko/remote/testconductor/TestConductorSpec.scala:92-116
  run throttledReceiveTest = init
    .then(state' = ruled(state, Receive, TokenBucket))
    .then(state' = heardIn(state, 8))
    .then(state' = heardIn(state, 8))
    .then(state' = heardIn(state, 8))
    .expect(state.first == 8 and state.heardByA == 0 and invariant)
    .then(state' = ruled(state, Send, Unthrottled))
    .expect(state.first == 8 and invariant)
    .then(state' = ruled(state, Receive, Unthrottled))
    .expect(state.first == 0 and state.heardByA == 8 and invariant)

  // Also lines 346-358 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:305-311
  run newConnectionIsRuledTest = init
    .then(state' = ruled(state, Send, Blackhole))
    .then(state' = endedIn(state, Over, PeerClosed, Closed))
    .expect(state.endOfA == PeerClosed and invariant)
    .then(connect)
    .then(state' = saidIn(state, 3))
    .expect(state.refused == 0 and state.heardByB == 0 and invariant)

  // Also lines 339-342, 360-377 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:499-515
  run droppedPeerIsNotAcceptedTest = init
    .then(state' = ruled(state, Receive, Blackhole))
    .then(state' = endedIn(state, Over, PeerClosed, Closed))
    .then(peerConnects)
    .expect(state.phase == Over and state.endOfA == Open and state.endOfB == PeerClosed and invariant)
    .then(state' = ruled(state, Both, Unthrottled))
    .then(peerConnects)
    .expect(state.phase == Connected and state.endOfB == Open and invariant)
    .then(state' = heardIn(state, 3))
    .expect(state.heardByA == 3 and invariant)

  // The first payload does not wait for tokens, and the second one does.
  // Also lines 499-525, 551-560 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:360-377
  run peerWaitsForReceiveCommandTest = init
    .then(state' = ruled(state, Send, TokenBucket))
    .then(state' = endedIn(state, Over, PeerClosed, Closed))
    .then(peerConnects)
    .expect(state.phase == Waiting and invariant)
    .then(state' = heardIn(state, 8))
    .then(state' = heardIn(state, 8))
    .then(state' = ruled(state, Send, Blackhole))
    .then(state' = laterIn(state))
    .expect(state.phase == Waiting and state.first == 8 and state.second == 8 and invariant)
    .then(state' = ruled(state, Receive, TokenBucket))
    .expect(state.phase == Connected and state.heardByA == 8 and state.first == 8 and invariant)

  // Also lines 324-337, 570-574 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/transport/ThrottlerTransportAdapter.scala:499-515
  run waitingPeerEndsUnheardTest = init
    .then(state' = ruled(state, Send, Unthrottled))
    .then(state' = endedIn(state, Over, PeerClosed, Closed))
    .then(peerConnects)
    .then(state' = heardIn(state, 3))
    .then(state' = ruled(state, Both, Blackhole))
    .expect(state.phase == Over and state.endOfA == Open and state.endOfB == PeerClosed and state.heardByA == 0)
    .then(state' = ruled(state, Send, Unthrottled))
    .then(peerConnects)
    .then(disconnect)
    .expect(state.phase == Over and state.endOfA == Open and invariant)
    .then(state' = ruled(state, Receive, Unthrottled))
    .expect(state.phase == Over and state.heardByA == 0 and invariant)

  // The first payload finds the read that waits.
  // Also lines 150-158 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:297-303
  run unreadInputBeforeConfirmationTest = init
    .then(confirmedClose)
    .expect(state.endOfB == PeerClosed and invariant)
    .then(state' = heardIn(state, 3))
    .expect(state.heardByA == 3 and invariant)
    .then(state' = heardIn(state, 8))
    .expect(state.heardByA == 0 and state.unread == 8 and invariant)
    .then(state' = peerEndedIn(state))
    .expect(state.endOfA == Open and state.endOfB == Closed and invariant)
    .then(read)
    .expect(state.heardByA == 8 and state.endOfA == Open and invariant)
    .then(read)
    .expect(state.endOfA == ConfirmedClosed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:125-148
  run writeBeforeEndOfOutputTest = init
    .then(state' = ruled(state, Send, TokenBucket))
    .then(state' = saidIn(state, 12))
    .then(confirmedClose)
    .expect(state.phase == Closing and state.endOfB == Open and invariant)
    .then(state' = ruled(state, Send, Unthrottled))
    .expect(state.heardByB == 12 and state.endOfB == PeerClosed and state.phase == HalfClosed and invariant)
}
