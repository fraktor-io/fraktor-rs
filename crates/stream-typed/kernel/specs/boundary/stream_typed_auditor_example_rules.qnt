// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the auditor of the `stream_typed_actor_sink_ack` example promises: it reports every entry of its stream, then
// the end of the stream once, and stops. Its stream does not outlive it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:39-81
// spec: stream-typed/src/test/scala/docs/org/apache/pekko/stream/typed/ActorSourceSinkExample.scala:132-153
// Differences: none in the protocol of the sink. Pekko has no such auditor: its example shows only the messages.
module stream_typed_auditor_example_rules {
  // fraktor-added: bound of the entries that one stream offers.
  pure val MAX_ENTRIES = 4

  // fraktor-added: the report with which the auditor has ended.
  type End = Listening | Completed | Failed

  // fraktor-added: `entries` counts the entries that the auditor has reported, and `offered` the ones of the
  // source. `stopped` and `streamEnded` tell whether the actors of the auditor and of the source have ended.
  type Contract = { opened: bool, offered: int, entries: int, end: End, stopped: bool, streamEnded: bool }

  // fraktor-added: a new auditor without a stream.
  pure val initial: Contract =
    { opened: false, offered: 0, entries: 0, end: Listening, stopped: false, streamEnded: false }

  // fraktor-added: the stream runs.
  pure def opens(c: Contract): Contract = { ...c, opened: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:56-60
  pure def takes(c: Contract): Contract = { ...c, offered: c.offered + 1, entries: c.entries + 1 }

  // fraktor-added: the auditor reports `end` and stops, and the stream has ended or is cancelled.
  pure def ends(c: Contract, end: End): Contract = { ...c, end: end, stopped: true, streamEnded: true }

  // fraktor-added: the promises to the stream and to the reader of the output.
  pure def contractHolds(c: Contract): bool = and {
    not(c.opened) implies c == initial,
    c.entries == c.offered,
    c.stopped == (c.end != Listening),
    c.streamEnded == c.stopped,
  }
}
