// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a persistent actor reports of a message that its command handler does not handle: a warning in
// the log for each of the four failed requests to the stores, nothing for `RecoveryCompleted`, a death
// pact for `Terminated`, and an `UnhandledMessage` on the event stream for everything else. A message
// that the command handler handles leaves none of them.
//
// The messages arrive after the recovery. persistence_panicking_hooks_contract.qnt has the failures
// that call a hook, and persistence_snapshot_recovery_contract.qnt the recovery.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:315-345, actor/src/main/scala/org/apache/pekko/actor/Actor.scala:547-552, actor/src/main/scala/org/apache/pekko/actor/Actor.scala:658-663
// spec: persistence/src/test/scala/org/apache/pekko/persistence/EventSourcedActorDeleteFailureSpec.scala:72-87
// Differences: none.
module persistence_unhandled_command_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/EventSourcedActorDeleteFailureSpec.scala:75
  // The lowest number, one between, and 9 for the `Long.MaxValue` of the test.
  pure val SEQUENCE_NRS = Set(0, 1, 9)

  // fraktor-added: the number of a step that reports none.
  pure val NO_NUMBER = -1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:315-345
  // `Terminated` and the other messages are the two cases of `Actor.unhandled`.
  type Message =
    | RecoveryCompleted
    | SaveSnapshotFailure
    | DeleteSnapshotFailure
    | DeleteSnapshotsFailure
    | DeleteMessagesFailure
    | Terminated
    | OtherMessage

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:315-345
  // A death pact shows as the error that the supervisor logs.
  type Report =
    | Silent
    | SaveSnapshotWarning
    | DeleteSnapshotWarning
    | DeleteSnapshotsWarning
    | DeleteMessagesWarning
    | DeathPact
    | Published

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:218-223
  type Phase = Running | Stopped

  // fraktor-added: what a replay compares. `delivered` counts the messages that the command handler
  // got. `reports`, `report` and `sequenceNr` tell what the last of them left.
  type Observed = { phase: Phase, delivered: int, reports: int, report: Report, sequenceNr: int }

  // fraktor-added: one record. The last three fields have the message of the last step, for the invariants.
  type State = { observed: Observed, message: Message, number: int, handled: bool }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init
    | Receive({ message: Message, sequenceNr: int, handled: bool })
    | Rest

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:795-803
  // The recovery is over, and the actor handled its `RecoveryCompleted`.
  pure val initial: State = {
    observed: { phase: Running, delivered: 0, reports: 0, report: Silent, sequenceNr: NO_NUMBER },
    message: RecoveryCompleted,
    number: NO_NUMBER,
    handled: true,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:547-552
  pure def arrived(s: State, message: Message, sequenceNr: int, handled: bool): State = {
    observed: { ...s.observed, delivered: s.observed.delivered + 1, reports: 0, report: Silent, sequenceNr: NO_NUMBER },
    message: message,
    number: sequenceNr,
    handled: handled,
  }

  // fraktor-added: one report that names a sequence number.
  pure def reported(s: State, report: Report, sequenceNr: int): State =
    { ...s, observed: { ...s.observed, reports: 1, report: report, sequenceNr: sequenceNr } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:660
  // The default supervisor stops the actor.
  pure def died(s: State): State =
    { ...s, observed: { ...s.observed, phase: Stopped, reports: 1, report: DeathPact } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:315-345
  pure def unhandled(s: State, message: Message, sequenceNr: int): State =
    match message {
      | RecoveryCompleted => s
      | SaveSnapshotFailure => reported(s, SaveSnapshotWarning, sequenceNr)
      | DeleteSnapshotFailure => reported(s, DeleteSnapshotWarning, sequenceNr)
      | DeleteSnapshotsFailure => reported(s, DeleteSnapshotsWarning, sequenceNr)
      | DeleteMessagesFailure => reported(s, DeleteMessagesWarning, sequenceNr)
      | Terminated => died(s)
      | OtherMessage => reported(s, Published, sequenceNr)
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:547-552
  pure def received(s: State, message: Message, sequenceNr: int, handled: bool): State = {
    val quiet = arrived(s, message, sequenceNr, handled)
    if (handled) quiet else unhandled(quiet, message, sequenceNr)
  }

  // fraktor-added: the last message was `message`, and the command handler did not handle it.
  pure def unhandledWas(s: State, message: Message): bool = s.message == message and not(s.handled)

  // fraktor-added: what one message left in a running actor.
  pure def left(delivered: int, report: Report, sequenceNr: int): Observed = {
    phase: Running,
    delivered: delivered,
    reports: if (report == Silent) 0 else 1,
    report: report,
    sequenceNr: sequenceNr,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:795-803
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:547-552
  action receive(message: Message, sequenceNr: int, handled: bool): bool = all {
    state.observed.phase == Running,
    state' = received(state, message, sequenceNr, handled),
    lastAction' = Receive({ message: message, sequenceNr: sequenceNr, handled: handled }),
  }

  // fraktor-added: keeps the model from a dead end when the actor has stopped.
  action rest: bool = all {
    state.observed.phase == Stopped,
    state' = state,
    lastAction' = Rest,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet message = oneOf(Set(
      RecoveryCompleted,
      SaveSnapshotFailure,
      DeleteSnapshotFailure,
      DeleteSnapshotsFailure,
      DeleteMessagesFailure,
      Terminated,
      OtherMessage,
    ))
    nondet sequenceNr = oneOf(SEQUENCE_NRS)
    nondet handled = oneOf(Set(true, false))
    any { receive(message, sequenceNr, handled), rest }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/EventSourcedActorDeleteFailureSpec.scala:81-87
  val handledMessagesLeaveNoReport: bool = state.handled implies state.observed.reports == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:317
  val recoveryCompletedIsMuted: bool = state.message == RecoveryCompleted implies state.observed.reports == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:318-323
  val failedSavesAreWarned: bool =
    (state.observed.report == SaveSnapshotWarning) == unhandledWas(state, SaveSnapshotFailure)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:324-329
  val failedSnapshotDeletionsAreWarned: bool =
    (state.observed.report == DeleteSnapshotWarning) == unhandledWas(state, DeleteSnapshotFailure)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:330-335
  val failedSnapshotRangeDeletionsAreWarned: bool =
    (state.observed.report == DeleteSnapshotsWarning) == unhandledWas(state, DeleteSnapshotsFailure)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/EventSourcedActorDeleteFailureSpec.scala:72-79
  val failedMessageDeletionsAreWarned: bool =
    (state.observed.report == DeleteMessagesWarning) == unhandledWas(state, DeleteMessagesFailure)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:661
  val onlyOtherMessagesArePublished: bool =
    (state.observed.report == Published) == unhandledWas(state, OtherMessage)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:660
  val onlyTerminatedStopsTheActor: bool = and {
    (state.observed.phase == Stopped) == unhandledWas(state, Terminated),
    (state.observed.report == DeathPact) == unhandledWas(state, Terminated),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:318-342
  // A warning has the number of its request, and a published message is the one that arrived.
  val reportsNameTheirNumber: bool =
    not(Set(Silent, DeathPact).contains(state.observed.report)) implies state.observed.sequenceNr == state.number

  // fraktor-added: what `quint verify` checks.
  val invariant: bool = and {
    handledMessagesLeaveNoReport,
    recoveryCompletedIsMuted,
    failedSavesAreWarned,
    failedSnapshotDeletionsAreWarned,
    failedSnapshotRangeDeletionsAreWarned,
    failedMessageDeletionsAreWarned,
    onlyOtherMessagesArePublished,
    onlyTerminatedStopsTheActor,
    reportsNameTheirNumber,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:317
  run recoveryCompletedIsMutedTest = init
    .then(receive(RecoveryCompleted, 0, false))
    .expect(state.observed == left(1, Silent, NO_NUMBER) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:318-323
  run failedSaveIsWarnedTest = init
    .then(receive(SaveSnapshotFailure, 1, false))
    .expect(state.observed == left(1, SaveSnapshotWarning, 1) and invariant)
    .then(receive(SaveSnapshotFailure, 9, true))
    .expect(state.observed == left(2, Silent, NO_NUMBER) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:324-329
  run failedSnapshotDeletionIsWarnedTest = init
    .then(receive(DeleteSnapshotFailure, 1, false))
    .expect(state.observed == left(1, DeleteSnapshotWarning, 1) and invariant)
    .then(receive(DeleteSnapshotFailure, 9, true))
    .expect(state.observed == left(2, Silent, NO_NUMBER) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:330-335
  run failedSnapshotRangeDeletionIsWarnedTest = init
    .then(receive(DeleteSnapshotsFailure, 1, false))
    .expect(state.observed == left(1, DeleteSnapshotsWarning, 1) and invariant)
    .then(receive(DeleteSnapshotsFailure, 9, true))
    .expect(state.observed == left(2, Silent, NO_NUMBER) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/EventSourcedActorDeleteFailureSpec.scala:72-79
  run failedMessageDeletionIsWarnedTest = init
    .then(receive(DeleteMessagesFailure, 9, false))
    .expect(state.observed == left(1, DeleteMessagesWarning, 9) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/EventSourcedActorDeleteFailureSpec.scala:81-87
  run handledFailureIsNotWarnedTest = init
    .then(receive(DeleteMessagesFailure, 9, true))
    .expect(state.observed == left(1, Silent, NO_NUMBER) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:661
  run otherMessageIsPublishedTest = init
    .then(receive(OtherMessage, 0, false))
    .expect(state.observed == left(1, Published, 0) and invariant)
    .then(receive(OtherMessage, 1, true))
    .expect(state.observed == left(2, Silent, NO_NUMBER) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Actor.scala:660
  run terminatedStopsTheActorTest = init
    .then(receive(Terminated, 0, true))
    .expect(state.observed == left(1, Silent, NO_NUMBER) and invariant)
    .then(receive(Terminated, 0, false))
    .expect(state.observed == { ...left(2, DeathPact, NO_NUMBER), phase: Stopped } and invariant)
}
