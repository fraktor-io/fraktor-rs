// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What a connection of the `stream_tcp_echo` example promises to the stage that drives it and to its peer:
// it ends once, with the event of its last command or with an error, and loses no write that it accepted
// unless it is aborted or fails.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/TcpConnection.scala:110-361
// spec: actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala:427-634
// Differences: a write after a close command is refused with an error, where Pekko ignores it (:126-157).
module stream_tcp_echo_example_rules {
  // fraktor-added: bound of the refused and accepted writes, and of the messages of the peer, in one run.
  pure val MAX_MESSAGES = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/io/Tcp.scala:216-249
  type Command = NoCommand | Close | ConfirmedClose | Abort

  // fraktor-added: what a poll returns, by the names of `TcpConnectionEvent`. `Quiet` is no event. A write
  // that is refused answers `RefusedAsClosed` (`IoErrorKind::Closed`) or `RefusedAsReset` (`IoErrorKind::Other`).
  type Event =
    | Quiet
    | Received
    | WriteAck
    | PeerClosed
    | ConfirmedClosed
    | Closed
    | Aborted
    | ErrorClosed
    | RefusedAsClosed
    | RefusedAsReset

  // fraktor-added: how one side has ended its output, as the other side sees it.
  type End = Open | Finished | Reset

  // fraktor-added: what the stage and the peer see. `event` is the answer to the last call, and `last` the
  // event that has ended the connection. `written` counts the accepted writes, of which `acked` have been
  // acknowledged and `dropped` have been lost. `delivered` counts the payloads that the peer has read, and
  // `arrived` the ones of the peer, each of them `asked` for. `output` is how the connection has ended its
  // output, and `noticed` what the peer has read of that end.
  type Contract = {
    command: Command,
    event: Event,
    last: Event,
    ends: int,
    written: int,
    refused: int,
    acked: int,
    dropped: int,
    delivered: int,
    asked: int,
    arrived: int,
    late: bool,
    output: End,
    noticed: End,
  }

  // fraktor-added: a new connection.
  pure val initial: Contract = {
    command: NoCommand,
    event: Quiet,
    last: Quiet,
    ends: 0,
    written: 0,
    refused: 0,
    acked: 0,
    dropped: 0,
    delivered: 0,
    asked: 0,
    arrived: 0,
    late: false,
    output: Open,
    noticed: Open,
  }

  // fraktor-added: a poll finds nothing, or the stage or the peer has done something else than a poll.
  pure def quiet(c: Contract): Contract = { ...c, event: Quiet }

  // fraktor-added: the connection ends with `event`.
  pure def ends(c: Contract, event: Event): Contract = { ...c, event: event, last: event, ends: c.ends + 1 }

  // fraktor-added: the connection takes a write.
  pure def accepts(c: Contract): Contract =
    { ...c, event: Quiet, written: c.written + 1, late: c.late or c.command != NoCommand }

  // fraktor-added: the connection refuses a write, and tells whether it was reset or closed.
  pure def refuses(c: Contract): Contract =
    { ...c, event: if (c.command == Abort) RefusedAsReset else RefusedAsClosed, refused: c.refused + 1 }

  // fraktor-added: a write is acknowledged, and the peer has read its `payloads`.
  pure def acknowledges(c: Contract, payloads: int): Contract =
    { ...c, event: WriteAck, acked: c.acked + 1, delivered: c.delivered + payloads }

  // fraktor-added: each event has its cause. `peerGone` tells whether the peer has ended its output.
  pure def eventHasCause(c: Contract, peerGone: bool): bool = match c.event {
    | Quiet => true
    | Received => c.arrived <= c.asked
    | WriteAck => c.command != Abort
    | PeerClosed => peerGone and c.command == NoCommand
    | ConfirmedClosed => peerGone and c.command == ConfirmedClose
    | Closed => c.command == Close
    | Aborted => c.command == Abort
    | ErrorClosed => peerGone
    | RefusedAsClosed => c.command != Abort and (c.command != NoCommand or c.ends > 0)
    | RefusedAsReset => c.command == Abort
  }

  // fraktor-added: `waiting` counts the accepted writes that are neither acknowledged nor lost.
  pure def contractHolds(c: Contract, waiting: int, peerGone: bool): bool = and {
    eventHasCause(c, peerGone),
    c.ends <= 1,
    not(c.late),
    c.written == c.acked + c.dropped + waiting,
    c.dropped > 0 implies c.command == Abort or c.last == ErrorClosed,
    c.last == Closed or c.last == ConfirmedClosed implies waiting == 0,
    c.output == Reset implies c.command == Abort,
    c.output == Finished implies c.command != NoCommand and waiting == 0,
    c.noticed != Open implies c.noticed == c.output,
  }
}
