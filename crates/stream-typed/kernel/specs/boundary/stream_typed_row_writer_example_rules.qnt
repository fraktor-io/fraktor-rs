// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the row writer of the `stream_typed_actor_sink_ack` example promises to its stream and to the reader of
// its output: at most one batch waits for the disk, no row is lost without a report, and the writer stops once.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:53-111
// spec: stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/ActorSourceSinkSpec.scala:74-92
// Differences: none in the protocol of the sink. Pekko has no such writer: its example shows only the messages.
module stream_typed_row_writer_example_rules {
  // fraktor-added: the rows of a full batch.
  pure val BATCH_SIZE = 2

  // fraktor-added: bound of the rows that one stream offers.
  pure val MAX_ROWS = 5

  // fraktor-added: how the source of the stream has ended.
  type Upstream = Flowing | Finished | Broken

  // fraktor-added: the report with which the writer has ended.
  type End = Working | Completed | Failed

  // fraktor-added: `offered` counts the rows that the source has emitted, and `rows` the ones that the writer
  // has reported. `waits` counts the reports of a full batch. `stored` and `dropped` are the numbers of the last
  // report, and `confirmed` the rows that the disk has stored. `stopped` tells whether the actor has ended.
  type Contract = {
    upstream: Upstream,
    offered: int,
    opened: bool,
    rows: int,
    waits: int,
    stored: int,
    confirmed: int,
    dropped: int,
    end: End,
    stopped: bool,
  }

  // fraktor-added: a new writer without a stream.
  pure val initial: Contract = {
    upstream: Flowing,
    offered: 0,
    opened: false,
    rows: 0,
    waits: 0,
    stored: 0,
    confirmed: 0,
    dropped: 0,
    end: Working,
    stopped: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSinkStage.scala:75-80
  pure def opens(c: Contract): Contract = { ...c, opened: true }

  // fraktor-added: the source emits a row.
  pure def offers(c: Contract): Contract = { ...c, offered: c.offered + 1 }

  // fraktor-added: the source ends as `upstream`.
  pure def sourceEnds(c: Contract, upstream: Upstream): Contract = { ...c, upstream: upstream }

  // fraktor-added: the writer reports `count` rows, of which the last one may fill the batch.
  pure def takes(c: Contract, count: int, full: bool): Contract =
    { ...c, rows: c.rows + count, waits: c.waits + (if (full) 1 else 0) }

  // fraktor-added: the disk has stored `count` rows.
  pure def stores(c: Contract, count: int): Contract =
    { ...c, stored: c.stored + count, confirmed: c.confirmed + count }

  // fraktor-added: the writer stores its last `rest` rows and stops.
  pure def completes(c: Contract, rest: int): Contract =
    { ...c, stored: c.stored + rest, end: Completed, stopped: true }

  // fraktor-added: the writer gives `rest` rows up and stops.
  pure def fails(c: Contract, rest: int): Contract = { ...c, dropped: rest, end: Failed, stopped: true }

  // fraktor-added: the rows that the writer has reported and the disk has not stored.
  pure def outstanding(c: Contract): int = c.rows - c.confirmed

  // fraktor-added: a writer that works has reported exactly what the disk has stored, and holds the stream up
  // only for a full batch. It works on after the end of the source only until the disk has stored that batch.
  pure def workingHolds(c: Contract): bool = and {
    not(c.stopped),
    c.stored == c.confirmed,
    c.dropped == 0,
    c.upstream != Broken,
    c.rows < c.offered implies outstanding(c) == BATCH_SIZE,
    c.upstream == Finished implies outstanding(c) == BATCH_SIZE,
  }

  // fraktor-added: the promises to the stream and to the reader of the output.
  pure def contractHolds(c: Contract): bool = and {
    c.rows > 0 or c.end != Working implies c.opened,
    c.rows <= c.offered,
    c.waits * BATCH_SIZE <= c.rows,
    outstanding(c) <= BATCH_SIZE,
    match c.end {
      | Working => workingHolds(c)
      | Completed => and {
          c.stopped,
          c.upstream == Finished,
          c.rows == c.offered,
          c.stored == c.rows,
          c.dropped == 0,
          outstanding(c) < BATCH_SIZE,
        }
      | Failed => and {
          c.stopped,
          c.upstream == Broken,
          c.stored == c.confirmed,
          c.rows == c.stored + c.dropped,
        }
    },
  }
}
