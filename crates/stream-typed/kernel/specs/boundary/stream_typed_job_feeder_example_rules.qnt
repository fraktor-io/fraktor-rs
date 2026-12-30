// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the job feeder of the `stream_typed_actor_source_backpressure` example promises to its stream and to the
// reader of its output: one job for each acknowledgement, a completion after the last one, and a stop with a
// count of the unsent jobs when the stream ends.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSource.scala:62-99
// spec: stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/ActorSourceSinkSpec.scala:157-175
// Differences: none in the protocol of the source. The feeder of Pekko's example stops when it has sent the
// completion, and this one stops when its stream has ended, so that it also notices a cancellation.
module stream_typed_job_feeder_example_rules {
  // fraktor-added: the jobs of a feeder that has some.
  pure val JOBS = 3

  // fraktor-added: how the stream has ended, as the consumer sees it.
  type Consumer = Open | Completed | Cancelled | Failed

  // fraktor-added: `sent` counts the jobs that the feeder has reported and sent, and `received` the ones that the
  // consumer has. `finished` tells whether the feeder has reported that no job is left, `unsent` is the number of
  // its last report, and `stopped` tells whether the actor has ended.
  type Contract = {
    started: bool,
    jobs: int,
    sent: int,
    received: int,
    finished: bool,
    unsent: int,
    consumer: Consumer,
    stopped: bool,
  }

  // fraktor-added: no feeder runs yet.
  pure val initial: Contract = {
    started: false,
    jobs: 0,
    sent: 0,
    received: 0,
    finished: false,
    unsent: 0,
    consumer: Open,
    stopped: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/test/scala/docs/org/apache/pekko/stream/typed/ActorSourceSinkExample.scala:76-81
  // The feeder runs its stream with `jobs` jobs.
  pure def starts(c: Contract, jobs: int): Contract = { ...c, started: true, jobs: jobs }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/test/scala/docs/org/apache/pekko/stream/typed/ActorSourceSinkExample.scala:109-111
  pure def sends(c: Contract): Contract = { ...c, sent: c.sent + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/test/scala/docs/org/apache/pekko/stream/typed/ActorSourceSinkExample.scala:112-114
  // The feeder has no job left and completes its stream.
  pure def finishes(c: Contract): Contract = { ...c, finished: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSource.scala:86-92
  // The consumer gets the waiting job.
  pure def receives(c: Contract): Contract = { ...c, received: c.received + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSource.scala:86-87
  // The stream ends as `consumer`, its actor stops, and the feeder reports `unsent` jobs and stops too.
  pure def ends(c: Contract, consumer: Consumer, unsent: int): Contract =
    { ...c, consumer: consumer, unsent: unsent, stopped: true }

  // fraktor-added: the promises to the stream and to the reader of the output.
  pure def contractHolds(c: Contract): bool = and {
    c.received <= c.sent,
    c.sent <= c.jobs,
    c.stopped == (c.consumer != Open),
    c.unsent == (if (c.stopped) c.jobs - c.sent else 0),
    match c.consumer {
      | Open => not(c.finished) and c.sent == (if (c.started) c.received + 1 else 0)
      | Completed => c.finished and c.received == c.jobs
      | Cancelled => not(c.finished) and c.sent == c.received + 1
      | Failed => not(c.finished) and c.sent == c.received + 2
    },
  }
}
