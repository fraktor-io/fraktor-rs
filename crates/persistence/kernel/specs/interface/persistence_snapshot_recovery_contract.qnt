// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How a persistent actor recovers from the snapshots of the local store: which snapshot it is offered,
// where the replay of the events starts, and when the recovery fails.
//
// Each step is one whole recovery of an actor with EVENTS events. The step chooses the snapshots that
// the store has, whether the actor can do without a snapshot, and what the actor makes of the offer.
// local_snapshot_store_load_contract.qnt has the snapshots that are deleted during a load.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:693-751, persistence/src/main/scala/org/apache/pekko/persistence/snapshot/local/LocalSnapshotStore.scala:53-127
// spec: persistence/src/test/scala/org/apache/pekko/persistence/SnapshotSpec.scala:134-157, persistence/src/test/scala/org/apache/pekko/persistence/SnapshotFailureRobustnessSpec.scala:135-275, persistence/src/test/scala/org/apache/pekko/persistence/SnapshotDecodeFailureSpec.scala:57-82
// Differences: none.
module persistence_snapshot_recovery_contract {
  // fraktor-added: the events of the actor, one more than the newest snapshot.
  pure val EVENTS = 5

  // fraktor-added: one snapshot more than a load tries.
  pure val PLACES = Set(1, 2, 3, 4)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/resources/reference.conf:290
  pure val MAX_LOAD_ATTEMPTS = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/local/LocalSnapshotStore.scala:111-119
  // The bytes of a Damaged snapshot are no snapshot. The serializer refuses the state of a Refused one.
  type Saved = Absent | Readable | Damaged | Refused

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:697-711
  type Offer = Handled | Unhandled | Thrown

  // fraktor-added: what a step chooses.
  type Scene = { saved: int -> Saved, optional: bool, offer: Offer }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/local/LocalSnapshotStore.scala:110-127
  type Load = NoSnapshot | Loaded(int) | Failed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:693-751
  type Phase = NotStarted | Running | Stopped

  // fraktor-added: what a replay compares. `unloaded` counts the errors of the store, and `failures` those of
  // the actor. `offered` and `replayedFrom` are sequence numbers, or 0 without an offer or a replay.
  type Observed = { phase: Phase, unloaded: int, offered: int, unhandled: bool, replayedFrom: int, failures: int }

  // fraktor-added: one record.
  type State = { scene: Scene, observed: Observed }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no actor has recovered.
  pure val initial: State = {
    scene: { saved: PLACES.mapBy(_ => Absent), optional: false, offer: Handled },
    observed: { phase: NotStarted, unloaded: 0, offered: 0, unhandled: false, replayedFrom: 0, failures: 0 },
  }

  // fraktor-added: the highest number of a set, or 0.
  pure def newest(numbers: Set[int]): int = numbers.fold(0, (high, n) => if (n > high) n else high)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/local/LocalSnapshotStore.scala:55-62
  pure def tried(saved: int -> Saved, attempts: int): Set[int] = {
    val present = PLACES.filter(p => saved.get(p) != Absent)
    present.filter(p => present.filter(q => q > p).size() < attempts)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/local/LocalSnapshotStore.scala:110-127
  pure def loaded(saved: int -> Saved, attempts: int): Load = {
    val candidates = tried(saved, attempts)
    val readable = newest(candidates.filter(p => saved.get(p) == Readable))
    if (candidates == Set()) NoSnapshot else if (readable > 0) Loaded(readable) else Failed
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/local/LocalSnapshotStore.scala:119-121
  pure def unloaded(saved: int -> Saved, attempts: int): int = {
    val candidates = tried(saved, attempts)
    val readable = newest(candidates.filter(p => saved.get(p) == Readable))
    candidates.filter(p => p > readable).size()
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:712-716
  pure def replaying(errors: int, offered: int, unhandled: bool, first: int): Observed =
    { phase: Running, unloaded: errors, offered: offered, unhandled: unhandled, replayedFrom: first, failures: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:161-179
  pure def failing(errors: int, offered: int): Observed =
    { phase: Stopped, unloaded: errors, offered: offered, unhandled: false, replayedFrom: 0, failures: 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:693-745
  pure def recovered(scene: Scene, load: Load, errors: int): Observed = match load {
    | NoSnapshot => replaying(errors, 0, false, 1)
    | Failed => if (scene.optional) replaying(errors, 0, false, 1) else failing(errors, 0)
    | Loaded(n) => match scene.offer {
        | Handled => replaying(errors, n, false, n + 1)
        | Unhandled => replaying(errors, n, true, 1)
        | Thrown => failing(errors, n)
      }
  }

  // fraktor-added: the recovery of a scene with the attempts of the store.
  pure def outcome(scene: Scene): Observed =
    recovered(scene, loaded(scene.saved, MAX_LOAD_ATTEMPTS), unloaded(scene.saved, MAX_LOAD_ATTEMPTS))

  // fraktor-added: no actor has recovered.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:693-751
  action recover(scene: Scene): bool = state' = { scene: scene, observed: outcome(scene) }

  // fraktor-added: an actor recovers with any snapshots.
  action step: bool = {
    nondet saved = PLACES.setOfMaps(Set(Absent, Readable, Damaged, Refused)).oneOf()
    nondet optional = Set(true, false).oneOf()
    nondet offer = Set(Handled, Unhandled, Thrown).oneOf()
    recover({ saved: saved, optional: optional, offer: offer })
  }

  // fraktor-added: negative control, an offer that is not handled shortens the replay.
  action mutantUnhandledOfferShortensTheReplay: bool = {
    nondet place = PLACES.oneOf()
    val saved = PLACES.mapBy(p => if (p == place) Readable else Absent)
    val scene = { saved: saved, optional: false, offer: Unhandled }
    state' = { scene: scene, observed: replaying(0, place, true, place + 1) }
  }

  // fraktor-added: negative control, a state that the serializer refuses ends the load.
  action mutantRefusedStateEndsTheLoad: bool = {
    nondet place = Set(2, 3, 4).oneOf()
    val saved = PLACES.mapBy(p => if (p == place) Refused else if (p < place) Readable else Absent)
    val scene = { saved: saved, optional: false, offer: Handled }
    state' = { scene: scene, observed: failing(0, 0) }
  }

  // fraktor-added: negative control, the store tries every snapshot.
  action mutantTriesEverySnapshot: bool = {
    nondet unreadable = Set(Damaged, Refused).oneOf()
    val saved = PLACES.mapBy(p => if (p == 1) Readable else unreadable)
    val scene = { saved: saved, optional: false, offer: Handled }
    state' = { scene: scene, observed: recovered(scene, loaded(saved, 4), unloaded(saved, 4)) }
  }

  // fraktor-added: negative control, a failed load stops an actor that can do without a snapshot.
  action mutantOptionalSnapshotStopsTheActor: bool = {
    nondet place = PLACES.oneOf()
    val saved = PLACES.mapBy(p => if (p == place) Damaged else Absent)
    state' = { scene: { saved: saved, optional: true, offer: Handled }, observed: failing(1, 0) }
  }

  // fraktor-added: negative control, the actor stops without an error in the log.
  action mutantHidesTheFailure: bool = {
    nondet place = PLACES.oneOf()
    val saved = PLACES.mapBy(p => if (p == place) Readable else Absent)
    val scene = { saved: saved, optional: false, offer: Thrown }
    state' = { scene: scene, observed: { ...failing(0, place), failures: 0 } }
  }

  // fraktor-added: the walks of this negative control.
  action mutantUnhandledOfferShortensTheReplayStep: bool = any { step, mutantUnhandledOfferShortensTheReplay }

  // fraktor-added: the walks of this negative control.
  action mutantRefusedStateEndsTheLoadStep: bool = any { step, mutantRefusedStateEndsTheLoad }

  // fraktor-added: the walks of this negative control.
  action mutantTriesEverySnapshotStep: bool = any { step, mutantTriesEverySnapshot }

  // fraktor-added: the walks of this negative control.
  action mutantOptionalSnapshotStopsTheActorStep: bool = any { step, mutantOptionalSnapshotStopsTheActor }

  // fraktor-added: the walks of this negative control.
  action mutantHidesTheFailureStep: bool = any { step, mutantHidesTheFailure }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:697-716
  // No event is lost: the replay starts right after the snapshot that the actor took over, or at the first event.
  val noEventIsSkipped: bool = state.observed.phase == Running implies
    state.observed.replayedFrom == (if (state.observed.unhandled) 1 else state.observed.offered + 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:161-179
  // An actor stops with one error in the log, and only then.
  val stopsWithAnError: bool = and {
    state.observed.phase == Stopped implies state.observed.failures == 1 and state.observed.replayedFrom == 0,
    state.observed.phase == Running implies state.observed.failures == 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/local/LocalSnapshotStore.scala:55-62
  val triesTheNewestOnly: bool = and {
    state.observed.unloaded <= MAX_LOAD_ATTEMPTS,
    state.observed.offered > 0 implies and {
      state.scene.saved.get(state.observed.offered) == Readable,
      state.observed.unloaded < MAX_LOAD_ATTEMPTS,
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/local/LocalSnapshotStore.scala:114-125
  // A readable snapshot among the ones that a load tries is always offered.
  val findsAReadableSnapshot: bool = PLACES.forall(p => and {
    state.observed.phase != NotStarted,
    state.scene.saved.get(p) == Readable,
    PLACES.filter(q => q > p and state.scene.saved.get(q) != Absent).size() < MAX_LOAD_ATTEMPTS,
  } implies state.observed.offered >= p)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:735-745
  // Only the actor itself stops the recovery of an actor whose snapshot is optional.
  val optionalSnapshotNeverStops: bool =
    state.observed.phase == Stopped and state.scene.optional implies state.scene.offer == Thrown and state.observed.offered > 0

  // fraktor-added: what `quint verify` checks.
  val invariant: bool = and {
    noEventIsSkipped,
    stopsWithAnError,
    triesTheNewestOnly,
    findsAReadableSnapshot,
    optionalSnapshotNeverStops,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/SnapshotSpec.scala:147-157
  run unhandledOfferReplaysEveryEventTest = init
    .then(recover({ saved: PLACES.mapBy(_ => Readable), optional: false, offer: Unhandled }))
    .expect(state.observed == replaying(0, 4, true, 1) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/SnapshotFailureRobustnessSpec.scala:135-164
  run damagedSnapshotFallsBackTest = init
    .then(recover({ saved: Map(1 -> Readable, 2 -> Damaged, 3 -> Absent, 4 -> Absent), optional: false, offer: Handled }))
    .expect(state.observed == replaying(1, 1, false, 2) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/SnapshotFailureRobustnessSpec.scala:166-199
  run threeDamagedSnapshotsStopTheActorTest = init
    .then(recover({ saved: PLACES.mapBy(p => if (p == 1) Readable else Damaged), optional: false, offer: Handled }))
    .expect(state.observed == failing(3, 0) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/SnapshotFailureRobustnessSpec.scala:251-275
  run optionalSnapshotReplaysEveryEventTest = init
    .then(recover({ saved: Map(1 -> Damaged, 2 -> Damaged, 3 -> Absent, 4 -> Absent), optional: true, offer: Handled }))
    .expect(state.observed == replaying(2, 0, false, 1) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/test/scala/org/apache/pekko/persistence/SnapshotDecodeFailureSpec.scala:57-82
  run thrownOfferStopsTheActorTest = init
    .then(recover({ saved: PLACES.mapBy(p => if (p == 1) Readable else Absent), optional: false, offer: Thrown }))
    .expect(state.observed == failing(0, 1) and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantUnhandledOfferShortensTheReplayTest = init.then(mutantUnhandledOfferShortensTheReplay).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantRefusedStateEndsTheLoadTest = init.then(mutantRefusedStateEndsTheLoad).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantTriesEverySnapshotTest = init.then(mutantTriesEverySnapshot).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantOptionalSnapshotStopsTheActorTest = init.then(mutantOptionalSnapshotStopsTheActor).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantHidesTheFailureTest = init.then(mutantHidesTheFailure).expect(not(invariant))
}
