// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// `auditor` of the `stream_typed_actor_sink_ack` example behind `ActorSink::actor_ref`: the entries of the stream, the
// message at its end, the stop of the auditor, and the end of a stream whose auditor has stopped. The replay runs a
// real stream into the real actor.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:39-81
// spec: stream-typed/src/test/scala/docs/org/apache/pekko/stream/typed/ActorSourceSinkExample.scala:132-153
// Differences: none in the protocol of the sink. Pekko has no such auditor: its example shows only the messages.
//
// Actions and what the replay does. Each step lasts until no actor has work left:
// - `open` -> runs `every_reading(8)` into `audit_sink(auditor)`
// - `offerEntry` -> the source emits the next entry
// - `completeSource`, `failSource` -> the source completes or fails
// - `endFromOutside` -> the auditor gets an `AuditEvent::Completed` that the stream did not send
// - `lateEntry` -> the auditor gets an `AuditEvent::Entry` after its stop
//
// Left out: a stream that starts after its auditor has stopped, and a full buffer of the source, which takes 8
// entries.
module stream_typed_auditor_example_impl {
  import stream_typed_auditor_example_rules as contract from "../boundary/stream_typed_auditor_example_rules"

  // fraktor-added: `failed` tells whether the source has failed.
  type State = { failed: bool, seen: contract::Contract }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a new auditor without a stream.
  pure val initial: State = { failed: false, seen: contract::initial }

  // fraktor-added: the stream runs into the auditor.
  pure def flowing(s: State): bool = s.seen.opened and not(s.seen.stopped)

  // fraktor-added: the stream has not emitted anything. The negative controls start here, so that each of them shows
  // the same numbers in every walk.
  pure def fresh(s: State): bool = flowing(s) and s.seen.offered == 0

  // fraktor-added: start of every walk.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:46-54
  action open: bool = all {
    not(state.seen.opened),
    state' = { ...state, seen: contract::opens(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:56-60
  action offerEntry: bool = all {
    flowing(state),
    state.seen.offered < contract::MAX_ENTRIES,
    state' = { ...state, seen: contract::takes(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:62-66
  action completeSource: bool = all {
    flowing(state),
    state' = { ...state, seen: contract::ends(state.seen, contract::Completed) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:70-74
  action failSource: bool = all {
    flowing(state),
    state' = { failed: true, seen: contract::ends(state.seen, contract::Failed) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:48-49
  // The sink watches the auditor and cancels the stream when it stops.
  action endFromOutside: bool = all {
    flowing(state),
    state' = { ...state, seen: contract::ends(state.seen, contract::Completed) },
  }

  // fraktor-added: the auditor has stopped, so nothing changes.
  action lateEntry: bool = all {
    state.seen.stopped,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    open,
    offerEntry,
    completeSource,
    failSource,
    endFromOutside,
    lateEntry,
  }

  // fraktor-added: negative control, an auditor that does not report an entry.
  action mutantSkipsEntry: bool = all {
    fresh(state),
    state' = { ...state, seen: { ...contract::takes(state.seen), entries: 0 } },
  }

  // fraktor-added: next-state relation with `mutantSkipsEntry`.
  action mutantSkipsEntryStep: bool = any { open, mutantSkipsEntry }

  // fraktor-added: negative control, an auditor that reports the completion and does not stop.
  action mutantOutlivesCompletion: bool = all {
    fresh(state),
    state' = {
      ...state,
      seen: { ...contract::ends(state.seen, contract::Completed), stopped: false },
    },
  }

  // fraktor-added: next-state relation with `mutantOutlivesCompletion`.
  action mutantOutlivesCompletionStep: bool = any { open, mutantOutlivesCompletion }

  // fraktor-added: negative control, an auditor that reports the failure and does not stop.
  action mutantOutlivesFailure: bool = all {
    fresh(state),
    state' = {
      failed: true,
      seen: { ...contract::ends(state.seen, contract::Failed), stopped: false },
    },
  }

  // fraktor-added: next-state relation with `mutantOutlivesFailure`.
  action mutantOutlivesFailureStep: bool = any { open, mutantOutlivesFailure }

  // fraktor-added: negative control, an auditor that reports a failure as a completion.
  action mutantHidesFailure: bool = all {
    fresh(state),
    state' = { failed: true, seen: contract::ends(state.seen, contract::Completed) },
  }

  // fraktor-added: next-state relation with `mutantHidesFailure`.
  action mutantHidesFailureStep: bool = any { open, mutantHidesFailure }

  // fraktor-added: negative control, a stream that runs on after its auditor has stopped.
  action mutantStreamOutlivesAuditor: bool = all {
    fresh(state),
    state' = {
      ...state,
      seen: { ...contract::ends(state.seen, contract::Completed), streamEnded: false },
    },
  }

  // fraktor-added: next-state relation with `mutantStreamOutlivesAuditor`.
  action mutantStreamOutlivesAuditorStep: bool = any { open, mutantStreamOutlivesAuditor }

  // fraktor-added: negative control, an auditor that reports an entry after the end.
  action mutantReportsLateEntry: bool = all {
    state.seen.stopped,
    state.seen.offered == 0,
    state' = { ...state, seen: { ...state.seen, entries: 1 } },
  }

  // fraktor-added: next-state relation with `mutantReportsLateEntry`.
  action mutantReportsLateEntryStep: bool = any { open, completeSource, mutantReportsLateEntry }

  // fraktor-added: the auditor reports a failure exactly when the source has failed.
  val failureIsReported: bool = state.failed == (state.seen.end == contract::Failed)

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    failureIsReported,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:56-66
  run entriesComeBeforeTheCompletionTest = init
    .then(open).then(2.reps(_ => offerEntry)).then(completeSource)
    .expect(state.seen.entries == 2 and state.seen.end == contract::Completed and state.seen.stopped and invariant)
    .then(lateEntry).expect(state.seen.entries == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:70-74
  run failureStopsTheAuditorTest = init
    .then(open).then(offerEntry).then(failSource)
    .expect(state.seen.end == contract::Failed and state.seen.stopped and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSinkStage.scala:48-49
  run stoppedAuditorCancelsTheStreamTest = init
    .then(open).then(endFromOutside).expect(state.seen.streamEnded and invariant)

  // fraktor-added: each negative control breaks the invariant.
  run mutantsBreakTheInvariantTest = init
    .then(open).then(mutantSkipsEntry).expect(not(invariant))
    .then(init).then(open).then(mutantOutlivesCompletion).expect(not(invariant))
    .then(init).then(open).then(mutantOutlivesFailure).expect(not(invariant))
    .then(init).then(open).then(mutantHidesFailure).expect(not(invariant))
    .then(init).then(open).then(mutantStreamOutlivesAuditor).expect(not(invariant))
    .then(init).then(open).then(completeSource).then(mutantReportsLateEntry).expect(not(invariant))
}
