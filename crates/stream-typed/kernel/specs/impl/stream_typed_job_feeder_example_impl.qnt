// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// `job_feeder` of the `stream_typed_actor_source_backpressure` example, which runs a stream with
// `ActorSource::actor_ref_with_backpressure` and feeds it from a queue: the next job after each acknowledgement,
// the completion when the queue is empty, and the stop when the watched actor of the stream ends. The replay runs
// the real feeder with its real stream.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSource.scala:62-99
// spec: stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/ActorSourceSinkSpec.scala:157-175
// Differences: none in the protocol of the source. The feeder of Pekko's example stops when it has sent the
// completion, and this one stops when its stream has ended, so that it also notices a cancellation.
//
// Actions and what the replay does. Each step lasts until no actor has work left:
// - `startWithJobs`, `startWithoutJobs` -> spawns `job_feeder` with three jobs or none
// - `requestOne`, `requestTwo` -> the consumer requests one or two jobs
// - `cancel` -> a kill switch in front of the consumer cancels the stream
// - `strayTaken` -> the feeder gets a `FeederCommand::JobTaken` that the stream did not send
// - `lateTaken` -> the feeder gets a `FeederCommand::JobTaken` after its stop
//
// Left out: a stray acknowledgement after the last job, which only completes the stream early, and a stream that
// does not start.
module stream_typed_job_feeder_example_impl {
  import stream_typed_job_feeder_example_rules as contract from "../boundary/stream_typed_job_feeder_example_rules"

  // fraktor-added: `left` counts the jobs in the queue of the feeder. While the stream is open, one more job
  // waits in the stream for the consumer.
  type State = { left: int, seen: contract::Contract }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no feeder runs yet.
  pure val initial: State = { left: 0, seen: contract::initial }

  // fraktor-added: the feeder works, and its stream has a waiting job.
  pure def feeds(s: State): bool = s.seen.started and s.seen.consumer == contract::Open

  // fraktor-added: the consumer has `received` jobs and the stream is open. The negative controls start here, so
  // that each of them shows the same numbers in every walk.
  pure def feedsAfter(s: State, received: int): bool = feeds(s) and s.seen.received == received

  // fraktor-added: the actor of the stream has ended, and the feeder reports its queue and stops.
  pure def streamEnds(s: State, consumer: contract::Consumer): State =
    { ...s, seen: contract::ends(s.seen, consumer, s.left) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/test/scala/docs/org/apache/pekko/stream/typed/ActorSourceSinkExample.scala:107-115
  // The feeder sends the next job. With an empty queue it completes the stream, whose last job is taken.
  pure def advances(s: State): State =
    if (s.left > 0) { left: s.left - 1, seen: contract::sends(s.seen) }
    else streamEnds({ ...s, seen: contract::finishes(s.seen) }, contract::Completed)

  // fraktor-added: the feeder starts with `jobs` jobs and sends the first one without an acknowledgement.
  pure def startsWith(s: State, jobs: int): State = advances({ left: jobs, seen: contract::starts(s.seen, jobs) })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSource.scala:86-97
  // The waiting job goes to the consumer, and the feeder gets its acknowledgement.
  pure def taken(s: State): State = advances({ ...s, seen: contract::receives(s.seen) })

  // fraktor-added: start of every walk.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/test/scala/docs/org/apache/pekko/stream/typed/ActorSourceSinkExample.scala:76-81
  action startWithJobs: bool = all {
    not(state.seen.started),
    state' = startsWith(state, contract::JOBS),
  }

  // fraktor-added: the queue is empty from the start.
  action startWithoutJobs: bool = all {
    not(state.seen.started),
    state' = startsWith(state, 0),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/ActorSourceSinkSpec.scala:157-175
  action requestOne: bool = all {
    feeds(state),
    state' = taken(state),
  }

  // fraktor-added: the second job reaches a consumer that waits for it. After the last job, the stream has ended.
  action requestTwo: bool = all {
    feeds(state),
    val once = taken(state)
    state' = if (feeds(once)) taken(once) else once,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSource.scala:86-87
  action cancel: bool = all {
    feeds(state),
    state' = streamEnds(state, contract::Cancelled),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSource.scala:74-76
  // The feeder sends a job too early, so the stream fails and loses both of its jobs.
  action strayTaken: bool = all {
    feeds(state),
    state.left > 0,
    state' = streamEnds(advances(state), contract::Failed),
  }

  // fraktor-added: the feeder has stopped, so nothing changes.
  action lateTaken: bool = all {
    state.seen.stopped,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    startWithJobs,
    startWithoutJobs,
    requestOne,
    requestTwo,
    cancel,
    strayTaken,
    lateTaken,
  }

  // fraktor-added: negative control, a feeder that sends its second job without an acknowledgement.
  action mutantSendsAhead: bool = all {
    not(state.seen.started),
    state' = { left: 1, seen: contract::sends(contract::sends(contract::starts(state.seen, 3))) },
  }

  // fraktor-added: next-state relation with `mutantSendsAhead`.
  action mutantSendsAheadStep: bool = any { mutantSendsAhead }

  // fraktor-added: negative control, a feeder without jobs that does not complete its stream.
  action mutantWaitsWithoutJobs: bool = all {
    not(state.seen.started),
    state' = { left: 0, seen: contract::starts(state.seen, 0) },
  }

  // fraktor-added: next-state relation with `mutantWaitsWithoutJobs`.
  action mutantWaitsWithoutJobsStep: bool = any { mutantWaitsWithoutJobs }

  // fraktor-added: negative control, a feeder that does not send the next job after an acknowledgement.
  action mutantIgnoresTaken: bool = all {
    feedsAfter(state, 0),
    state' = { ...state, seen: contract::receives(state.seen) },
  }

  // fraktor-added: next-state relation with `mutantIgnoresTaken`.
  action mutantIgnoresTakenStep: bool = any { startWithJobs, mutantIgnoresTaken }

  // fraktor-added: negative control, a feeder that completes its stream while a job is left.
  action mutantDropsLastJob: bool = all {
    feedsAfter(state, 1),
    state' = {
      ...state,
      seen: contract::ends(contract::finishes(contract::receives(state.seen)), contract::Completed, 0),
    },
  }

  // fraktor-added: next-state relation with `mutantDropsLastJob`.
  action mutantDropsLastJobStep: bool = any { startWithJobs, requestOne, mutantDropsLastJob }

  // fraktor-added: negative control, a feeder that does not complete its stream after the last job.
  action mutantForgetsTheEnd: bool = all {
    feedsAfter(state, 2),
    state' = { ...state, seen: contract::receives(state.seen) },
  }

  // fraktor-added: next-state relation with `mutantForgetsTheEnd`.
  action mutantForgetsTheEndStep: bool = any { startWithJobs, requestOne, mutantForgetsTheEnd }

  // fraktor-added: negative control, a feeder that does not notice the end of its stream.
  action mutantOutlivesCancellation: bool = all {
    feedsAfter(state, 1),
    state' = { ...state, seen: { ...state.seen, consumer: contract::Cancelled } },
  }

  // fraktor-added: next-state relation with `mutantOutlivesCancellation`.
  action mutantOutlivesCancellationStep: bool = any { startWithJobs, requestOne, mutantOutlivesCancellation }

  // fraktor-added: negative control, a feeder that counts the job that waits in the stream as unsent.
  action mutantCountsWaitingJob: bool = all {
    feedsAfter(state, 1),
    state' = { ...state, seen: contract::ends(state.seen, contract::Cancelled, 2) },
  }

  // fraktor-added: next-state relation with `mutantCountsWaitingJob`.
  action mutantCountsWaitingJobStep: bool = any { startWithJobs, requestOne, mutantCountsWaitingJob }

  // fraktor-added: negative control, a feeder that sends on after its stream has ended.
  action mutantSendsAfterCancellation: bool = all {
    state.seen.consumer == contract::Cancelled,
    state.seen.received == 1,
    state' = { left: 0, seen: contract::sends(state.seen) },
  }

  // fraktor-added: next-state relation with `mutantSendsAfterCancellation`.
  action mutantSendsAfterCancellationStep: bool = any { startWithJobs, requestOne, cancel, mutantSendsAfterCancellation }

  // fraktor-added: negative control, a stream that keeps a second job although the first one still waits.
  action mutantQueuesSecondJob: bool = all {
    feedsAfter(state, 0),
    state' = { left: 1, seen: contract::sends(state.seen) },
  }

  // fraktor-added: next-state relation with `mutantQueuesSecondJob`.
  action mutantQueuesSecondJobStep: bool = any { startWithJobs, mutantQueuesSecondJob }

  // fraktor-added: negative control, a feeder that does not notice the failure of its stream.
  action mutantOutlivesFailure: bool = all {
    feedsAfter(state, 0),
    state' = { left: 1, seen: { ...contract::sends(state.seen), consumer: contract::Failed } },
  }

  // fraktor-added: next-state relation with `mutantOutlivesFailure`.
  action mutantOutlivesFailureStep: bool = any { startWithJobs, mutantOutlivesFailure }

  // fraktor-added: what the feeder has not sent is still in its queue.
  val nothingIsForgotten: bool = state.left == state.seen.jobs - state.seen.sent

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    nothingIsForgotten,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/ActorSourceSinkSpec.scala:157-175
  run eachAcknowledgementSendsOneJobTest = init
    .then(startWithJobs).expect(state.seen.sent == 1 and state.seen.received == 0 and invariant)
    .then(requestOne).expect(state.seen.sent == 2 and state.seen.received == 1 and invariant)
    .then(requestOne).expect(state.seen.sent == 3 and state.left == 0 and not(state.seen.finished) and invariant)
    .then(requestOne).expect(state.seen.consumer == contract::Completed and state.seen.unsent == 0 and invariant)
    .then(lateTaken).expect(state.seen.sent == 3 and invariant)

  // fraktor-added: a request for more jobs than there are ends with the last one.
  run emptyQueueCompletesTheStreamTest = init
    .then(startWithoutJobs).expect(state.seen.finished and state.seen.stopped and invariant)
    .then(init).then(startWithJobs).then(2.reps(_ => requestTwo))
    .expect(state.seen.received == 3 and state.seen.consumer == contract::Completed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/ActorSource.scala:86-87
  run cancellationStopsTheFeederTest = init
    .then(startWithJobs).then(requestOne).then(cancel)
    .expect(state.seen.stopped and state.seen.unsent == 1 and not(state.seen.finished) and invariant)
    .then(lateTaken).expect(state.seen.sent == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefBackpressureSource.scala:74-76
  run earlyJobFailsTheStreamTest = init
    .then(startWithJobs).then(strayTaken)
    .expect(state.seen.consumer == contract::Failed and state.seen.unsent == 1 and invariant)

  // fraktor-added: each negative control breaks the invariant.
  run mutantsBreakTheInvariantTest = init
    .then(mutantSendsAhead).expect(not(invariant))
    .then(init).then(mutantWaitsWithoutJobs).expect(not(invariant))
    .then(init).then(startWithJobs).then(mutantIgnoresTaken).expect(not(invariant))
    .then(init).then(startWithJobs).then(requestOne).then(mutantDropsLastJob).expect(not(invariant))
    .then(init).then(startWithJobs).then(requestTwo).then(mutantForgetsTheEnd).expect(not(invariant))
    .then(init).then(startWithJobs).then(requestOne).then(mutantOutlivesCancellation).expect(not(invariant))
    .then(init).then(startWithJobs).then(requestOne).then(mutantCountsWaitingJob).expect(not(invariant))
    .then(init).then(startWithJobs).then(requestOne).then(cancel).then(mutantSendsAfterCancellation)
    .expect(not(invariant))
    .then(init).then(startWithJobs).then(mutantQueuesSecondJob).expect(not(invariant))
    .then(init).then(startWithJobs).then(mutantOutlivesFailure).expect(not(invariant))
}
