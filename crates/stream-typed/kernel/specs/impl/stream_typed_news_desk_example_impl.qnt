// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// `news_desk` of the `stream_typed_pubsub_materializer` example, which reads a typed topic on a materializer of its
// own context, next to an archive that reads the same topic on the materializer of the system. The replay runs the
// real desk, topic, and streams.
//
// The general rules of both materializers and of the topic source are in
// `crates/stream/kernel/specs/interface/stream_typed_materializer_pubsub_contract.qnt`: `boundActorStops` for the
// end of the desk and `pubSubTopicConfirmSubscribe` for its subscription. This model adds the wiring of the desk.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/Materializer.scala:205-231
// spec: stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/MaterializerForTypedSpec.scala:64-78
// Differences: none in the materializer and the topic. Pekko's test has no such desk: its actor only stops.
//
// Actions and what the replay does. Each step lasts until no actor has work left:
// - `openArchive` -> runs `headlines` on the materializer of the system
// - `openDesk` -> spawns `news_desk` with `StreamTypedBundle::actor_materializer`
// - `refuseDesk` -> spawns `news_desk` with a function that returns an error
// - `openOnStoppedMaterializer` -> spawns `news_desk` with an actor materializer that is shut down already
// - `publish` -> runs a stream of one headline into `publish_to`
// - `closeDesk`, `closeAgain` -> sends `CloseDesk` to the desk
//
// Left out: slow readers and the shutdown of the system materializer, which the contract above covers.
module stream_typed_news_desk_example_impl {
  import stream_typed_news_desk_example_rules as contract from "../boundary/stream_typed_news_desk_example_rules"

  // fraktor-added: `refused` tells whether the desk could not run its stream, and `readsWhenClosed` keeps what its
  // reader had when the desk closed.
  type State = { refused: bool, readsWhenClosed: int, seen: contract::Contract }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a topic without subscribers.
  pure val initial: State = { refused: false, readsWhenClosed: 0, seen: contract::initial }

  // fraktor-added: the desk and the archive read, and nothing is published. The negative controls start here or in
  // the next state, so that each of them shows the same numbers in every walk.
  pure def bothRead(s: State): bool =
    s.seen.desk == contract::Open and s.seen.archiveStream == contract::Running and s.seen.published == 0

  // fraktor-added: the desk has closed, the archive reads, and nothing is published.
  pure def closedWithArchive(s: State): bool =
    s.seen.desk == contract::Closed and s.seen.archiveStream == contract::Running and s.seen.published == 0

  // fraktor-added: start of every walk.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/MaterializerForTypedSpec.scala:40-45
  action openArchive: bool = all {
    state.seen.archiveStream == contract::NotRun,
    state' = { ...state, seen: contract::archives(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/MaterializerForTypedSpec.scala:47-58
  action openDesk: bool = all {
    state.seen.desk == contract::Absent,
    state' = { ...state, seen: contract::opens(state.seen) },
  }

  // fraktor-added: the desk gets no materializer. In Pekko, the setup of the actor would throw.
  action refuseDesk: bool = all {
    state.seen.desk == contract::Absent,
    state' = { ...state, refused: true, seen: contract::refuses(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:491
  // The desk gets a materializer that runs no more streams.
  action openOnStoppedMaterializer: bool = all {
    state.seen.desk == contract::Absent,
    state' = { ...state, refused: true, seen: contract::refuses(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/PubSub.scala:67-73
  action publish: bool = all {
    state.seen.published < contract::MAX_HEADLINES,
    state' = { ...state, seen: contract::publishes(state.seen) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1063-1080
  action closeDesk: bool = all {
    state.seen.desk == contract::Open,
    state' = { ...state, readsWhenClosed: state.seen.deskReads, seen: contract::closes(state.seen) },
  }

  // fraktor-added: the desk has stopped, so nothing changes.
  action closeAgain: bool = all {
    state.seen.stopped,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    openArchive,
    openDesk,
    refuseDesk,
    openOnStoppedMaterializer,
    publish,
    closeDesk,
    closeAgain,
  }

  // fraktor-added: negative control, a desk without a materializer that does not stop.
  action mutantRefusedDeskLives: bool = all {
    state.seen == contract::initial,
    state' = { ...state, refused: true, seen: { ...contract::refuses(state.seen), stopped: false } },
  }

  // fraktor-added: next-state relation with `mutantRefusedDeskLives`.
  action mutantRefusedDeskLivesStep: bool = any { mutantRefusedDeskLives }

  // fraktor-added: negative control, a desk that opens although it has no materializer.
  action mutantRefusedDeskOpens: bool = all {
    state.seen == contract::initial,
    state' = { ...state, refused: true, seen: contract::opens(state.seen) },
  }

  // fraktor-added: next-state relation with `mutantRefusedDeskOpens`.
  action mutantRefusedDeskOpensStep: bool = any { mutantRefusedDeskOpens }

  // fraktor-added: negative control, a stream that subscribes to the topic although its materializer has stopped.
  action mutantRefusedDeskSubscribes: bool = all {
    state.seen == contract::initial,
    state' = { ...state, refused: true, seen: { ...contract::refuses(state.seen), subscribers: 1 } },
  }

  // fraktor-added: next-state relation with `mutantRefusedDeskSubscribes`.
  action mutantRefusedDeskSubscribesStep: bool = any { mutantRefusedDeskSubscribes }

  // fraktor-added: negative control, a stream that runs on after its desk has closed.
  action mutantStreamOutlivesDesk: bool = all {
    bothRead(state),
    state' = {
      ...state,
      seen: { ...contract::closes(state.seen), deskStream: contract::Running, subscribers: 2 },
    },
  }

  // fraktor-added: next-state relation with `mutantStreamOutlivesDesk`.
  action mutantStreamOutlivesDeskStep: bool = any { openArchive, openDesk, mutantStreamOutlivesDesk }

  // fraktor-added: negative control, a topic that keeps the aborted stream as a subscriber.
  action mutantCloseKeepsSubscription: bool = all {
    bothRead(state),
    state' = { ...state, seen: { ...contract::closes(state.seen), subscribers: 2 } },
  }

  // fraktor-added: next-state relation with `mutantCloseKeepsSubscription`.
  action mutantCloseKeepsSubscriptionStep: bool = any { openArchive, openDesk, mutantCloseKeepsSubscription }

  // fraktor-added: negative control, a desk whose stream completes as if the topic had ended.
  action mutantCloseCompletesStream: bool = all {
    bothRead(state),
    state' = { ...state, seen: { ...contract::closes(state.seen), deskStream: contract::Completed } },
  }

  // fraktor-added: next-state relation with `mutantCloseCompletesStream`.
  action mutantCloseCompletesStreamStep: bool = any { openArchive, openDesk, mutantCloseCompletesStream }

  // fraktor-added: negative control, a desk that takes the stream of the system with it.
  action mutantCloseAbortsArchive: bool = all {
    bothRead(state),
    state' = {
      ...state,
      seen: { ...contract::closes(state.seen), archiveStream: contract::Aborted, subscribers: 0 },
    },
  }

  // fraktor-added: next-state relation with `mutantCloseAbortsArchive`.
  action mutantCloseAbortsArchiveStep: bool = any { openArchive, openDesk, mutantCloseAbortsArchive }

  // fraktor-added: negative control, a desk that reports the end and does not stop.
  action mutantOutlivesClose: bool = all {
    bothRead(state),
    state' = { ...state, seen: { ...contract::closes(state.seen), stopped: false } },
  }

  // fraktor-added: next-state relation with `mutantOutlivesClose`.
  action mutantOutlivesCloseStep: bool = any { openArchive, openDesk, mutantOutlivesClose }

  // fraktor-added: negative control, a closed desk that still gets a headline.
  action mutantClosedDeskReads: bool = all {
    closedWithArchive(state),
    state' = { ...state, seen: { ...contract::publishes(state.seen), deskReads: 1 } },
  }

  // fraktor-added: next-state relation with `mutantClosedDeskReads`.
  action mutantClosedDeskReadsStep: bool = any { openArchive, openDesk, closeDesk, mutantClosedDeskReads }

  // fraktor-added: negative control, an archive that gets no headline after the desk has closed.
  action mutantArchiveMissesHeadline: bool = all {
    closedWithArchive(state),
    state' = { ...state, seen: { ...contract::publishes(state.seen), archiveReads: 0 } },
  }

  // fraktor-added: next-state relation with `mutantArchiveMissesHeadline`.
  action mutantArchiveMissesHeadlineStep: bool = any { openArchive, openDesk, closeDesk, mutantArchiveMissesHeadline }

  // fraktor-added: the reader of a closed desk gets nothing more.
  val closedDeskIsSilent: bool =
    state.seen.desk == contract::Closed implies state.seen.deskReads == state.readsWhenClosed

  // fraktor-added: the desk reports a refusal exactly when it could not run its stream.
  val refusalIsReported: bool = state.refused == (state.seen.desk == contract::Refused)

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    closedDeskIsSilent,
    refusalIsReported,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/MaterializerForTypedSpec.scala:64-78
  run closingAbortsOnlyTheStreamOfTheDeskTest = init
    .then(openArchive).then(openDesk).then(publish)
    .expect(state.seen.deskReads == 1 and state.seen.archiveReads == 1 and state.seen.subscribers == 2 and invariant)
    .then(closeDesk)
    .expect(state.seen.deskStream == contract::Aborted and state.seen.archiveStream == contract::Running and invariant)
    .then(publish).then(closeAgain)
    .expect(state.seen.deskReads == 1 and state.seen.archiveReads == 2 and state.seen.subscribers == 1 and invariant)

  // fraktor-added: a desk that is refused leaves the archive and the topic as they are.
  run refusedDeskLeavesNothingBehindTest = init
    .then(openArchive).then(refuseDesk).then(publish)
    .expect(state.seen.stopped and state.seen.subscribers == 1 and state.seen.archiveReads == 1 and invariant)
    .then(init).then(openOnStoppedMaterializer).then(closeAgain)
    .expect(state.seen.stopped and state.seen.subscribers == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-typed/src/main/scala/org/apache/pekko/stream/typed/scaladsl/PubSub.scala:32-33
  run streamsReadWhatIsPublishedLaterTest = init
    .then(publish).then(openDesk).then(publish).then(openArchive).then(publish)
    .expect(state.seen.deskReads == 2 and state.seen.archiveReads == 1 and invariant)

  // fraktor-added: each negative control breaks the invariant.
  run mutantsBreakTheInvariantTest = init
    .then(mutantRefusedDeskLives).expect(not(invariant))
    .then(init).then(mutantRefusedDeskOpens).expect(not(invariant))
    .then(init).then(mutantRefusedDeskSubscribes).expect(not(invariant))
    .then(init).then(openArchive).then(openDesk).then(mutantStreamOutlivesDesk).expect(not(invariant))
    .then(init).then(openArchive).then(openDesk).then(mutantCloseKeepsSubscription).expect(not(invariant))
    .then(init).then(openArchive).then(openDesk).then(mutantCloseCompletesStream).expect(not(invariant))
    .then(init).then(openArchive).then(openDesk).then(mutantCloseAbortsArchive).expect(not(invariant))
    .then(init).then(openArchive).then(openDesk).then(mutantOutlivesClose).expect(not(invariant))
    .then(init).then(openArchive).then(openDesk).then(closeDesk).then(mutantClosedDeskReads).expect(not(invariant))
    .then(init).then(openArchive).then(openDesk).then(closeDesk).then(mutantArchiveMissesHeadline)
    .expect(not(invariant))
}
