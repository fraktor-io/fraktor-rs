// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// `LoopbackSocket` of the `stream_tcp_echo` example: one step of the pending write, close, or read for each
// poll. The replay drives it over a real loopback connection, and a plain socket is the peer.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:110-361
// spec: actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:236-242, actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:387-425, actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:427-634
// Differences: the stage polls, where Pekko's selector sends `ChannelReadable` and `ChannelWritable`. So an
// empty write is acknowledged by the next poll, and a write that fails is reported by it.
//
// Actions and what the replay calls:
// - `writePayload`, `writeNothing` -> `write` with one byte and with none
// - `closeBoth`, `confirmedClose`, `abort` -> `close` with each command
// - `lateClose`, `lateConfirmedClose`, `lateAbort` -> the same calls after an abort or after the end
// - `resume`, `poll` -> `resume_reading`, `poll_event`
// - `peerSends`, `peerFinishes`, `peerResets` -> the peer writes a byte, ends its output, or resets
// - `peerLooks` -> the peer reads how the connection has ended
//
// Left out: a write that the peer holds up, whose size depends on the buffers of the platform, a second write
// before the acknowledgement of the first, which the stage never sends, and several messages in one read.
module stream_tcp_echo_example_impl {
  import stream_tcp_echo_example_rules as contract from "../boundary/stream_tcp_echo_example_rules"

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:439-454
  type Unsent = NothingUnsent | EmptyWrite | Payload

  // fraktor-added: `unsent` is the write in flight, `reading` tells whether a read is asked for, `inbound`
  // whether a message of the peer waits, and `peer` how the peer has ended its output. `peerGone` tells
  // whether the socket knows of that end.
  type State = {
    unsent: Unsent,
    reading: bool,
    inbound: bool,
    peer: contract::End,
    peerGone: bool,
    sent: int,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:50-53
  pure val initial: State = {
    unsent: NothingUnsent,
    reading: false,
    inbound: false,
    peer: contract::Open,
    peerGone: false,
    sent: 0,
    seen: contract::initial,
  }

  // fraktor-added: the connection has reported its end.
  pure def ended(s: State): bool = s.seen.ends > 0

  // fraktor-added: the accepted writes that still wait.
  pure def waiting(s: State): int = if (s.unsent == NothingUnsent) 0 else 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:346-348
  // An abort and the end of the connection stop the actor, so no later command has an effect.
  pure def takesNoCommand(s: State): bool = ended(s) or s.seen.command == contract::Abort

  // fraktor-added: the socket still reads, so the peer can act on it.
  pure def reads(s: State): bool = and {
    not(ended(s)),
    s.seen.command != contract::Abort,
    s.seen.command == contract::Close implies s.unsent != NothingUnsent,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:329-344
  pure def shutDown(s: State): State = match s.seen.command {
    | NoCommand => s
    | Abort => s
    | Close => { ...s, seen: { ...s.seen, output: contract::Finished } }
    | ConfirmedClose => {
        ...s,
        peerGone: s.peerGone or s.peer == contract::Reset,
        seen: { ...s.seen, output: contract::Finished },
      }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:315-344
  pure def commanded(s: State, command: contract::Command): State =
    if (takesNoCommand(s)) { ...s, seen: contract::quiet(s.seen) }
    else {
      val told = { ...s, seen: { ...contract::quiet(s.seen), command: command } }
      if (s.unsent == NothingUnsent) shutDown(told) else told
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:317-319
  pure def aborted(s: State): State =
    if (takesNoCommand(s)) { ...s, seen: contract::quiet(s.seen) }
    else {
      ...s,
      unsent: NothingUnsent,
      seen: {
        ...contract::quiet(s.seen),
        command: contract::Abort,
        dropped: s.seen.dropped + waiting(s),
        output: if (s.seen.output == contract::Open) contract::Reset else s.seen.output,
      },
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:169-182
  pure def written(s: State, write: Unsent): State =
    if (ended(s) or s.seen.command != contract::NoCommand)
      { ...s, seen: contract::refuses(s.seen) }
    else { ...s, unsent: write, seen: contract::accepts(s.seen) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:350-353
  pure def failed(s: State): State = {
    ...s,
    unsent: NothingUnsent,
    peerGone: true,
    seen: contract::ends({ ...s.seen, dropped: s.seen.dropped + waiting(s) }, contract::ErrorClosed),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:134-137
  pure def flushed(s: State): State =
    if (s.unsent == Payload and s.peer == contract::Reset) failed(s)
    else shutDown({
      ...s,
      unsent: NothingUnsent,
      seen: contract::acknowledges(s.seen, if (s.unsent == Payload) 1 else 0),
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:263-308
  pure def readOnce(s: State): State =
    if (not(s.reading) or s.peerGone) { ...s, seen: contract::quiet(s.seen) }
    else if (s.inbound) {
      ...s,
      reading: false,
      inbound: false,
      seen: { ...s.seen, event: contract::Received, arrived: s.seen.arrived + 1 },
    }
    else match s.peer {
      | Open => { ...s, seen: contract::quiet(s.seen) }
      | Reset => failed(s)
      | Finished => {
          ...s,
          peerGone: true,
          seen:
            if (s.seen.command == contract::ConfirmedClose) contract::ends(s.seen, contract::ConfirmedClosed)
            else { ...s.seen, event: contract::PeerClosed },
        }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:126-157
  pure def polled(s: State): State =
    if (ended(s)) { ...s, seen: contract::quiet(s.seen) }
    else if (s.unsent != NothingUnsent) flushed(s)
    else match s.seen.command {
      | Close => { ...s, seen: contract::ends(s.seen, contract::Closed) }
      | Abort => { ...s, seen: contract::ends(s.seen, contract::Aborted) }
      | ConfirmedClose =>
          if (s.peerGone) { ...s, seen: contract::ends(s.seen, contract::ConfirmedClosed) } else readOnce(s)
      | NoCommand => readOnce(s)
    }

  // fraktor-added: start of every walk.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:180-204
  action writePayload: bool = all {
    state.unsent == NothingUnsent,
    state.seen.written + state.seen.refused < contract::MAX_MESSAGES,
    state' = written(state, Payload),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:236-242
  action writeNothing: bool = all {
    state.unsent == NothingUnsent,
    state.seen.written + state.seen.refused < contract::MAX_MESSAGES,
    state' = written(state, EmptyWrite),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:427-449
  action closeBoth: bool = all {
    reads(state),
    state.seen.command == contract::NoCommand or state.seen.command == contract::ConfirmedClose,
    state.seen.command == contract::ConfirmedClose implies state.unsent == NothingUnsent,
    state' = commanded(state, contract::Close),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:492-556
  action confirmedClose: bool = all {
    not(ended(state)),
    state.seen.command == contract::NoCommand,
    state' = commanded(state, contract::ConfirmedClose),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:463-477
  action abort: bool = all {
    reads(state),
    state' = aborted(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:346-348
  action lateClose: bool = all {
    takesNoCommand(state),
    state' = commanded(state, contract::Close),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:346-348
  action lateConfirmedClose: bool = all {
    takesNoCommand(state),
    state' = commanded(state, contract::ConfirmedClose),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:346-348
  action lateAbort: bool = all {
    takesNoCommand(state),
    state' = aborted(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:387-425
  action resume: bool = all {
    reads(state),
    state' = {
      ...state,
      reading: true,
      seen: { ...contract::quiet(state.seen), asked: state.seen.asked + (if (state.reading) 0 else 1) },
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:110-157
  action poll: bool = state' = polled(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:123-135
  action peerSends: bool = all {
    reads(state),
    state.peer == contract::Open,
    not(state.inbound),
    state.sent < contract::MAX_MESSAGES,
    state' = { ...state, inbound: true, sent: state.sent + 1, seen: contract::quiet(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:569-603
  action peerFinishes: bool = all {
    reads(state),
    state.peer == contract::Open,
    state' = { ...state, peer: contract::Finished, seen: contract::quiet(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:605-634
  action peerResets: bool = all {
    reads(state),
    state.peer == contract::Open,
    not(state.inbound),
    state' = { ...state, peer: contract::Reset, seen: contract::quiet(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:463-477
  action peerLooks: bool = all {
    state.seen.output != contract::Open,
    state.seen.noticed == contract::Open,
    state.peer != contract::Reset,
    state.seen.command == contract::Abort implies state.seen.output == contract::Reset,
    state' = { ...state, seen: { ...contract::quiet(state.seen), noticed: state.seen.output } },
  }

  // fraktor-added: nothing happens to a connection that has ended.
  action rest: bool = all {
    ended(state),
    state' = { ...state, seen: contract::quiet(state.seen) },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    writePayload,
    writeNothing,
    closeBoth,
    confirmedClose,
    abort,
    lateClose,
    lateConfirmedClose,
    lateAbort,
    resume,
    poll,
    peerSends,
    peerFinishes,
    peerResets,
    peerLooks,
    rest,
  }

  // fraktor-added: the part of `step` without errors and aborts, whose walks close in the ordinary ways.
  action orderlyStep: bool =
    any { writePayload, closeBoth, confirmedClose, resume, poll, peerSends, peerFinishes, peerLooks }

  // fraktor-added: negative control, a close that does not wait for the write in flight.
  action mutantClosesBeforeWrite: bool = all {
    state.seen.command == contract::Close,
    state.unsent == Payload,
    state' = { ...state, seen: contract::ends(state.seen, contract::Closed) },
  }

  // fraktor-added: next-state relation with `mutantClosesBeforeWrite`.
  action mutantClosesBeforeWriteStep: bool = any { writePayload, closeBoth, mutantClosesBeforeWrite }

  // fraktor-added: negative control, an abort that sends the write in flight. The step also polls, which shows the event.
  action mutantAbortFlushes: bool = all {
    reads(state),
    state.unsent == Payload,
    state.peer != contract::Reset,
    state' = {
      ...state,
      unsent: NothingUnsent,
      seen: { ...contract::acknowledges(state.seen, 1), command: contract::Abort, output: contract::Reset },
    },
  }

  // fraktor-added: next-state relation with `mutantAbortFlushes`.
  action mutantAbortFlushesStep: bool = any { writePayload, mutantAbortFlushes }

  // fraktor-added: negative control, an abort that the peer takes for an ordinary end.
  action mutantAbortFinishes: bool = all {
    state.seen.command == contract::Abort,
    state.seen.output == contract::Reset,
    state.seen.noticed == contract::Open,
    state.peer != contract::Reset,
    state' = { ...state, seen: { ...contract::quiet(state.seen), noticed: contract::Finished } },
  }

  // fraktor-added: next-state relation with `mutantAbortFinishes`.
  action mutantAbortFinishesStep: bool = any { writePayload, poll, abort, mutantAbortFinishes }

  // fraktor-added: negative control, a confirmed close that does not wait for the end of the peer.
  action mutantConfirmsAlone: bool = all {
    state.seen.command == contract::ConfirmedClose,
    not(ended(state)),
    state.unsent == NothingUnsent,
    state.peer == contract::Open,
    not(state.inbound),
    state' = { ...state, seen: contract::ends(state.seen, contract::ConfirmedClosed) },
  }

  // fraktor-added: next-state relation with `mutantConfirmsAlone`.
  action mutantConfirmsAloneStep: bool = any { writePayload, poll, resume, confirmedClose, mutantConfirmsAlone }

  // fraktor-added: negative control, a confirmed close that reports the end of the peer as if no close was under way.
  action mutantForgetsConfirmedClose: bool = all {
    state.seen.command == contract::ConfirmedClose,
    not(ended(state)),
    state.unsent == NothingUnsent,
    state.reading,
    not(state.inbound),
    not(state.peerGone),
    state.peer == contract::Finished,
    state' = { ...state, peerGone: true, seen: { ...state.seen, event: contract::PeerClosed } },
  }

  // fraktor-added: next-state relation with `mutantForgetsConfirmedClose`.
  action mutantForgetsConfirmedCloseStep: bool = any { resume, confirmedClose, peerFinishes, mutantForgetsConfirmedClose }

  // fraktor-added: negative control, a confirmed close that waits for a peer that has reset the connection.
  action mutantWaitsForLostPeer: bool = all {
    state.seen.command == contract::ConfirmedClose,
    not(ended(state)),
    state.unsent == NothingUnsent,
    state.peer == contract::Reset,
    state' = { ...state, seen: contract::quiet(state.seen) },
  }

  // fraktor-added: next-state relation with `mutantWaitsForLostPeer`.
  action mutantWaitsForLostPeerStep: bool = any { peerResets, confirmedClose, mutantWaitsForLostPeer }

  // fraktor-added: negative control, a connection that accepts a write after a close command.
  action mutantWritesAfterClose: bool = all {
    state.seen.command != contract::NoCommand,
    state.unsent == NothingUnsent,
    state.seen.written + state.seen.refused < contract::MAX_MESSAGES,
    state' = { ...state, unsent: Payload, seen: contract::accepts(state.seen) },
  }

  // fraktor-added: next-state relation with `mutantWritesAfterClose`.
  action mutantWritesAfterCloseStep: bool = any { closeBoth, confirmedClose, mutantWritesAfterClose }

  // fraktor-added: negative control, a close that replaces an abort whose event is still due. The step also
  // polls, which shows the event.
  action mutantCloseReplacesAbort: bool = all {
    state.seen.command == contract::Abort,
    not(ended(state)),
    state' = { ...state, seen: contract::ends(state.seen, contract::Closed) },
  }

  // fraktor-added: next-state relation with `mutantCloseReplacesAbort`.
  action mutantCloseReplacesAbortStep: bool = any { writePayload, abort, mutantCloseReplacesAbort }

  // fraktor-added: negative control, a write after an abort that is refused as if the connection had closed.
  action mutantRefusesResetAsClosed: bool = all {
    state.seen.command == contract::Abort,
    state.seen.written + state.seen.refused < contract::MAX_MESSAGES,
    state' = {
      ...state,
      seen: { ...state.seen, event: contract::RefusedAsClosed, refused: state.seen.refused + 1 },
    },
  }

  // fraktor-added: next-state relation with `mutantRefusesResetAsClosed`.
  action mutantRefusesResetAsClosedStep: bool = any { poll, abort, mutantRefusesResetAsClosed }

  // fraktor-added: negative control, an abort that resets a connection that has already closed. The peer also
  // looks in this step, which shows the reset.
  action mutantLateAbortResets: bool = all {
    state.seen.last == contract::Closed,
    state.seen.noticed == contract::Open,
    state.peer != contract::Reset,
    state' = { ...state, seen: { ...contract::quiet(state.seen), noticed: contract::Reset } },
  }

  // fraktor-added: next-state relation with `mutantLateAbortResets`.
  action mutantLateAbortResetsStep: bool = any { writePayload, closeBoth, poll, mutantLateAbortResets }

  // fraktor-added: negative control, a read that the stage has not asked for.
  action mutantReadsUnasked: bool = all {
    reads(state),
    state.seen.command == contract::NoCommand,
    state.unsent == NothingUnsent,
    state.inbound,
    state.seen.arrived == 0,
    not(state.reading),
    state' = {
      ...state,
      inbound: false,
      seen: { ...state.seen, event: contract::Received, arrived: state.seen.arrived + 1 },
    },
  }

  // fraktor-added: next-state relation with `mutantReadsUnasked`.
  action mutantReadsUnaskedStep: bool = any { resume, poll, peerSends, mutantReadsUnasked }

  // fraktor-added: negative control, a connection that reports its end again.
  action mutantEndsTwice: bool = all {
    ended(state),
    state' = { ...state, seen: contract::ends(state.seen, state.seen.last) },
  }

  // fraktor-added: next-state relation with `mutantEndsTwice`.
  action mutantEndsTwiceStep: bool = any { closeBoth, poll, mutantEndsTwice }

  // fraktor-added: a socket whose peer has reset it cannot be written to, and one that knows of the end of its
  // peer has read every message.
  val nothingIsForgotten: bool = and {
    state.peerGone implies state.peer != contract::Open and not(state.inbound),
    state.sent == state.seen.arrived + (if (state.inbound) 1 else 0),
  }

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    contract::contractHolds(state.seen, waiting(state), state.peer != contract::Open),
    nothingIsForgotten,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:427-449
  run closeSendsTheWriteFirstTest = init
    .then(writePayload).then(closeBoth).expect(state.seen.output == contract::Open and invariant)
    .then(poll).expect(state.seen.event == contract::WriteAck and state.seen.output == contract::Finished and invariant)
    .then(poll).expect(state.seen.event == contract::Closed and invariant)
    .then(poll).expect(state.seen.event == contract::Quiet and state.seen.delivered == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:463-477
  run abortResetsTest = init
    .then(writePayload).then(abort).then(poll)
    .expect(state.seen.event == contract::Aborted and state.seen.delivered == 0 and invariant)
    .then(peerLooks).expect(state.seen.noticed == contract::Reset and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:346-348
  run closeAfterAbortIsIgnoredTest = init
    .then(writePayload).then(abort).then(lateClose).then(lateConfirmedClose).then(poll)
    .expect(state.seen.event == contract::Aborted and invariant)
    .then(lateClose).then(poll).expect(state.seen.event == contract::Quiet and invariant)
    .then(peerLooks).expect(state.seen.noticed == contract::Reset and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:346-348
  run abortAfterTheEndIsIgnoredTest = init
    .then(writePayload).then(closeBoth).then(poll).then(poll).then(lateAbort).then(poll)
    .expect(state.seen.event == contract::Quiet and state.seen.dropped == 0 and invariant)
    .then(writePayload).expect(state.seen.event == contract::RefusedAsClosed and invariant)
    .then(peerLooks).expect(state.seen.noticed == contract::Finished and invariant)

  // fraktor-added: a refused write tells an abort from an ordinary close, before and after the end.
  run refusalNamesItsCauseTest = init
    .then(closeBoth).then(writePayload).expect(state.seen.event == contract::RefusedAsClosed and invariant)
    .then(init).then(abort).then(writePayload).expect(state.seen.event == contract::RefusedAsReset and invariant)
    .then(poll).then(writeNothing).expect(state.seen.event == contract::RefusedAsReset and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:492-556
  run confirmedCloseWaitsForThePeerTest = init
    .then(writePayload).then(confirmedClose).then(poll).then(resume).then(poll)
    .expect(state.seen.event == contract::Quiet and invariant)
    .then(peerFinishes).then(poll).expect(state.seen.event == contract::ConfirmedClosed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:587-603
  run confirmedCloseAfterThePeerTest = init
    .then(peerFinishes).then(resume).then(poll).expect(state.seen.event == contract::PeerClosed and invariant)
    .then(writePayload).then(poll).then(confirmedClose).then(poll)
    .expect(state.seen.event == contract::ConfirmedClosed and state.seen.delivered == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:605-634
  run peerResetFailsTheConnectionTest = init
    .then(peerResets).then(resume).then(poll).expect(state.seen.event == contract::ErrorClosed and invariant)
    .then(init).then(peerResets).then(writePayload).then(poll)
    .expect(state.seen.event == contract::ErrorClosed and state.seen.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:334-341
  run confirmedCloseOfALostConnectionTest = init
    .then(peerResets).then(confirmedClose).then(poll)
    .expect(state.seen.event == contract::ConfirmedClosed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:387-425
  run pullModeTest = init
    .then(peerSends).then(poll).expect(state.seen.event == contract::Quiet and invariant)
    .then(resume).then(poll).expect(state.seen.event == contract::Received and invariant)
    .then(peerSends).then(poll).expect(state.seen.event == contract::Quiet and invariant)

  // fraktor-added: each negative control breaks the invariant, except `mutantWaitsForLostPeer`, which breaks no
  // promise in one step.
  run mutantsBreakTheInvariantTest = init
    .then(writePayload).then(closeBoth).then(mutantClosesBeforeWrite).expect(not(invariant))
    .then(init).then(writePayload).then(mutantAbortFlushes).expect(not(invariant))
    .then(init).then(abort).then(mutantAbortFinishes).expect(not(invariant))
    .then(init).then(confirmedClose).then(mutantConfirmsAlone).expect(not(invariant))
    .then(init).then(resume).then(confirmedClose).then(peerFinishes).then(mutantForgetsConfirmedClose)
    .expect(not(invariant))
    .then(init).then(closeBoth).then(mutantWritesAfterClose).expect(not(invariant))
    .then(init).then(peerSends).then(mutantReadsUnasked).expect(not(invariant))
    .then(init).then(closeBoth).then(poll).then(mutantEndsTwice).expect(not(invariant))
    .then(init).then(abort).then(mutantCloseReplacesAbort).expect(not(invariant))
    .then(init).then(abort).then(mutantRefusesResetAsClosed).expect(not(invariant))
    .then(init).then(closeBoth).then(poll).then(mutantLateAbortResets).expect(not(invariant))
}
