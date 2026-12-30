// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the news desk of the `stream_typed_pubsub_materializer` example promises: a desk that cannot run its stream
// reports it and stops without a subscription, and a desk that closes aborts its own stream and no other one.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/Materializer.scala:205-231
// spec: stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/MaterializerForTypedSpec.scala:64-78
// Differences: none in the materializer and the topic. Pekko's test has no such desk: its actor only stops.
module stream_typed_news_desk_example_rules {
  // fraktor-added: bound of the headlines of one walk.
  pure val MAX_HEADLINES = 4

  // fraktor-added: what the desk has reported last.
  type Desk = Absent | Open | Refused | Closed

  // fraktor-added: a stream as its reader sees it.
  type Reading = NotRun | Running | Completed | Aborted

  // fraktor-added: `published` counts the headlines. The desk reads into `deskStream`, and the archive, whose stream
  // belongs to the system, into `archiveStream`. The two `Reads` count the headlines that the readers have, and the
  // two `Missed` the ones before their streams ran. `subscribers` is the number that the topic tells, and `stopped`
  // tells whether the actor of the desk has ended.
  type Contract = {
    published: int,
    desk: Desk,
    stopped: bool,
    deskStream: Reading,
    deskReads: int,
    deskMissed: int,
    archiveStream: Reading,
    archiveReads: int,
    archiveMissed: int,
    subscribers: int,
  }

  // fraktor-added: a topic without subscribers.
  pure val initial: Contract = {
    published: 0,
    desk: Absent,
    stopped: false,
    deskStream: NotRun,
    deskReads: 0,
    deskMissed: 0,
    archiveStream: NotRun,
    archiveReads: 0,
    archiveMissed: 0,
    subscribers: 0,
  }

  // fraktor-added: 1 for a stream that runs, and 0 for any other one.
  pure def running(reading: Reading): int = if (reading == Running) 1 else 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/PubSub.scala:46-55
  // The archive reads what is published from now on.
  pure def archives(c: Contract): Contract =
    { ...c, archiveStream: Running, archiveMissed: c.published, subscribers: c.subscribers + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/MaterializerForTypedSpec.scala:66-72
  // The desk reads what is published from now on.
  pure def opens(c: Contract): Contract =
    { ...c, desk: Open, deskStream: Running, deskMissed: c.published, subscribers: c.subscribers + 1 }

  // fraktor-added: the desk cannot run its stream, reports it, and stops.
  pure def refuses(c: Contract): Contract = { ...c, desk: Refused, stopped: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/pubsub/TopicImpl.scala:110-113
  // Every subscriber gets the headline.
  pure def publishes(c: Contract): Contract = {
    ...c,
    published: c.published + 1,
    deskReads: c.deskReads + running(c.deskStream),
    archiveReads: c.archiveReads + running(c.archiveStream),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/MaterializerForTypedSpec.scala:64-78
  // The desk stops, its materializer aborts its stream, and the topic loses that subscriber.
  pure def closes(c: Contract): Contract =
    { ...c, desk: Closed, stopped: true, deskStream: Aborted, subscribers: c.subscribers - 1 }

  // fraktor-added: the promises to the topic, the readers, and the reader of the output.
  pure def contractHolds(c: Contract): bool = and {
    c.subscribers == running(c.deskStream) + running(c.archiveStream),
    match c.archiveStream {
      | NotRun => c.archiveReads == 0
      | Running => c.archiveReads == c.published - c.archiveMissed
      | Completed => false
      | Aborted => false
    },
    match c.desk {
      | Absent => c.deskStream == NotRun and c.deskReads == 0 and not(c.stopped)
      | Refused => c.deskStream == NotRun and c.deskReads == 0 and c.stopped
      | Open => c.deskStream == Running and c.deskReads == c.published - c.deskMissed and not(c.stopped)
      | Closed => c.deskStream == Aborted and c.deskReads <= c.published - c.deskMissed and c.stopped
    },
  }
}
