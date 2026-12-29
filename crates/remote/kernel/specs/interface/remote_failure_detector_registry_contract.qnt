// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The registry of failure detectors that several threads share, and the warning that a detector
// publishes when a heartbeat interval grows too large.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:27-99, remote/src/main/scala/org/apache/pekko/remote/PhiAccrualFailureDetector.scala:111-226
// spec: remote/src/test/scala/org/apache/pekko/remote/FailureDetectorRegistrySpec.scala:65-155
// Differences: none.
//
// No test of Pekko covers the warning or overlapping calls, so both follow the implementation. A heartbeat
// that another one overtakes after an outage may also warn of the interval that it then drops, because Pekko
// reads the state again to judge it (PhiAccrualFailureDetector.scala:145,156,191). That takes an exact order
// of two reads, which no caller can bring about, so the model leaves this warning out. Time is in
// milliseconds. The threshold of phi is the one at two standard deviations above the mean, as in
// remote_failure_detector_contract.qnt, so that the comparison is exact without logarithms.
module remote_failure_detector_registry_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/PhiAccrualFailureDetector.scala:102
  pure val FIRST_HEARTBEAT_ESTIMATE = 4

  // fraktor-added: the setting under test. 8 tells `/ 3 * 2` from `* 2 / 3`.
  pure val ACCEPTABLE_HEARTBEAT_PAUSE = 8

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/PhiAccrualFailureDetector.scala:171
  pure val WARNING_INTERVAL = ACCEPTABLE_HEARTBEAT_PAUSE / 3 * 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/PhiAccrualFailureDetector.scala:226
  pure val MIN_STD_DEVIATION = 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/PhiAccrualFailureDetector.scala:111-118
  pure val FIRST_HEARTBEAT: Detector = Monitored({
    oldest: FIRST_HEARTBEAT_ESTIMATE - FIRST_HEARTBEAT_ESTIMATE / 4,
    latest: FIRST_HEARTBEAT_ESTIMATE + FIRST_HEARTBEAT_ESTIMATE / 4,
    age: 0,
  })

  // fraktor-added: two resources tell which one a call and a warning are about.
  type Resource = First | Second

  // A monitored detector keeps its last two intervals and the time since its last heartbeat.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/PhiAccrualFailureDetector.scala:132
  type Detector = Absent | Monitored({ oldest: int, latest: int, age: int })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/PhiAccrualFailureDetector.scala:172-178
  type Warning = { address: Resource, interval: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:32-40
  type Answer = NotAsked | Available(bool) | Monitoring(bool)

  // `warnings` and `recorded` hold what the last call published and added to a history, and `created` how
  // many detectors it asked the factory for.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:29
  type State = {
    first: Detector, second: Detector, warnings: List[Warning], recorded: List[Warning], answer: Answer,
    created: int,
  }

  // fraktor-added: the call that a replay makes.
  type Action =
    | Init | Advance({ delta: int }) | Heartbeat({ resource: Resource }) | HeartbeatsOverlap({ resource: Resource })
    | RemoveOverlapsCreation({ resource: Resource })
    | RemoveOverlapsHeartbeat({ resource: Resource }) | IsAvailable({ resource: Resource })
    | IsMonitoring({ resource: Resource }) | Remove({ resource: Resource }) | Reset

  // fraktor-added: the registry as its callers see it.
  var state: State

  // fraktor-added: replay stimulus.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:29
  pure val initial: State =
    { first: Absent, second: Absent, warnings: [], recorded: [], answer: NotAsked, created: 0 }

  // fraktor-added: reads the detector of a resource.
  pure def detectorOf(s: State, resource: Resource): Detector = if (resource == First) s.first else s.second

  // fraktor-added: replaces the detector of a resource and forgets what the last call showed.
  pure def withDetector(s: State, resource: Resource, d: Detector): State = {
    first: if (resource == First) d else s.first, second: if (resource == Second) d else s.second,
    warnings: [], recorded: [], answer: NotAsked, created: 0,
  }

  // Twice the elapsed time against twice the mean, the pause and two standard deviations.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/PhiAccrualFailureDetector.scala:138-204
  pure def available(d: Detector): bool = match d {
    | Absent => true
    | Monitored(m) => {
        val spread = if (m.latest > m.oldest) m.latest - m.oldest else m.oldest - m.latest
        val deviation = if (spread > 2 * MIN_STD_DEVIATION) spread else 2 * MIN_STD_DEVIATION
        2 * m.age < m.oldest + m.latest + 2 * ACCEPTABLE_HEARTBEAT_PAUSE + 2 * deviation
      }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/PhiAccrualFailureDetector.scala:143-167
  pure def beaten(d: Detector): Detector = match d {
    | Absent => FIRST_HEARTBEAT
    | Monitored(m) =>
        if (available(d)) Monitored({ oldest: m.latest, latest: m.age, age: 0 }) else Monitored({ ...m, age: 0 })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/PhiAccrualFailureDetector.scala:170-180
  pure def warningsOf(intervals: List[Warning]): List[Warning] = intervals.select(w => w.interval >= WARNING_INTERVAL)

  // The interval that a heartbeat adds to the history. The first one after a failure adds none.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/PhiAccrualFailureDetector.scala:147-160
  pure def recordedBy(s: State, resource: Resource): List[Warning] = match detectorOf(s, resource) {
    | Absent => []
    | Monitored(m) => if (available(Monitored(m))) [{ address: resource, interval: m.age }] else []
  }

  // The first heartbeat of a resource creates its detector.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:46-67
  pure def createdBy(s: State, resource: Resource): int = if (detectorOf(s, resource) == Absent) 1 else 0

  // fraktor-added: the resource that a call is not about.
  pure def otherThan(resource: Resource): Resource = if (resource == First) Second else First

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:42-70
  pure def afterHeartbeat(s: State, resource: Resource): State = {
    val recorded = recordedBy(s, resource)
    val updated = withDetector(s, resource, beaten(detectorOf(s, resource)))
    { ...updated, recorded: recorded, warnings: warningsOf(recorded), created: createdBy(s, resource) }
  }

  // Two heartbeats read the same detector before either replaces it. Each publishes its warning. The one
  // that comes second starts again and adds an interval of 0. Without a detector the second call waits until
  // the first one has created the only one (DefaultFailureDetectorRegistry.scala:48-68).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/PhiAccrualFailureDetector.scala:145-166
  pure def afterOverlap(s: State, resource: Resource): State = {
    val read = recordedBy(s, resource)
    val once = beaten(detectorOf(s, resource))
    val recorded = read.concat(read).append({ address: resource, interval: 0 })
    { ...withDetector(s, resource, beaten(once)),
      recorded: recorded, warnings: warningsOf(recorded), created: createdBy(s, resource) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:29
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/PhiAccrualFailureDetector.scala:196
  action advance(delta: int): bool = {
    pure def older(d: Detector): Detector = match d {
      | Absent => Absent
      | Monitored(m) => Monitored({ ...m, age: m.age + delta })
    }
    all {
      state' = { ...initial, first: older(state.first), second: older(state.second) },
      lastAction' = Advance({ delta: delta }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:42-70
  action heartbeat(resource: Resource): bool = all {
    state' = afterHeartbeat(state, resource),
    lastAction' = Heartbeat({ resource: resource }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:42-70
  action heartbeatsOverlap(resource: Resource): bool = all {
    state' = afterOverlap(state, resource),
    lastAction' = HeartbeatsOverlap({ resource: resource }),
  }

  // The heartbeat found the detector before another call removed it, and updates one that is gone.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:44-45
  action removeOverlapsHeartbeat(resource: Resource): bool = all {
    detectorOf(state, resource) != Absent,
    state' = { ...afterHeartbeat(state, resource),
      first: if (resource == First) Absent else state.first,
      second: if (resource == Second) Absent else state.second },
    lastAction' = RemoveOverlapsHeartbeat({ resource: resource }),
  }

  // The removal of the other resource falls into the creation of a detector. It does not wait for the lock of
  // the creation, which then puts back the table that it began with (lines 72-82). So the removal is lost.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:52-66
  action removeOverlapsCreation(resource: Resource): bool = all {
    detectorOf(state, resource) == Absent,
    detectorOf(state, otherThan(resource)) != Absent,
    state' = afterHeartbeat(state, resource),
    lastAction' = RemoveOverlapsCreation({ resource: resource }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:32-35
  action isAvailable(resource: Resource): bool = all {
    state' = { ...state,
      warnings: [], recorded: [], created: 0, answer: Available(available(detectorOf(state, resource))) },
    lastAction' = IsAvailable({ resource: resource }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:37-40
  action isMonitoring(resource: Resource): bool = all {
    state' = { ...state,
      warnings: [], recorded: [], created: 0, answer: Monitoring(detectorOf(state, resource) != Absent) },
    lastAction' = IsMonitoring({ resource: resource }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:72-82
  action remove(resource: Resource): bool = all {
    state' = withDetector(state, resource, Absent),
    lastAction' = Remove({ resource: resource }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:84-90
  action reset: bool = all { state' = initial, lastAction' = Reset }

  // fraktor-added: every call for either resource.
  action step: bool = {
    nondet resource = Set(First, Second).oneOf()
    nondet delta = Set(3, 4, 14).oneOf()
    any {
      advance(delta), heartbeat(resource), heartbeatsOverlap(resource), removeOverlapsHeartbeat(resource),
      removeOverlapsCreation(resource),
      isAvailable(resource), isMonitoring(resource), remove(resource), reset,
    }
  }

  // fraktor-added: an incorrect call with the state that it claims.
  action mutantClaims(call: Action, claimed: State): bool = all { state' = claimed, lastAction' = call }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/PhiAccrualFailureDetector.scala:170-178
  val warnsOfEveryLongRecordedInterval: bool = state.warnings == warningsOf(state.recorded)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/PhiAccrualFailureDetector.scala:155-159
  val historyEndsWithTheRecordedInterval: bool = state.recorded.length() > 0 implies {
    val last = state.recorded[state.recorded.length() - 1]
    match detectorOf(state, last.address) {
      | Absent => lastAction == RemoveOverlapsHeartbeat({ resource: last.address })
      | Monitored(m) => m.latest == last.interval and m.age == 0
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:32-40
  val answersFollowTheDetector: bool = match lastAction {
    | IsAvailable(asked) => state.answer == Available(available(detectorOf(state, asked.resource)))
    | IsMonitoring(asked) => state.answer == Monitoring(detectorOf(state, asked.resource) != Absent)
    | _ => state.answer == NotAsked
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:72-90
  val removalForgetsTheDetector: bool = match lastAction {
    | Remove(removed) => detectorOf(state, removed.resource) == Absent
    | RemoveOverlapsHeartbeat(removed) => detectorOf(state, removed.resource) == Absent
    | Reset => state == initial
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:42-70
  val bothOverlappingHeartbeatsCount: bool = match lastAction {
    | HeartbeatsOverlap(both) => match detectorOf(state, both.resource) {
        | Absent => false
        | Monitored(m) => m.latest == 0 and m.age == 0
      }
    | _ => true
  }

  // A heartbeat asks for a detector when it is the first one, and overlapping first heartbeats ask for one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:48-60
  val oneDetectorIsCreatedForAResource: bool = match lastAction {
    | Heartbeat(_) => state.created == 0 or (state.created == 1 and state.recorded == [])
    | HeartbeatsOverlap(_) => state.created == 0 or (state.created == 1 and state.recorded.length() == 1)
    | RemoveOverlapsCreation(_) => state.created == 1
    | _ => state.created == 0
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:52-66
  val aCreationPutsItsTableBack: bool = match lastAction {
    | RemoveOverlapsCreation(new) =>
        detectorOf(state, new.resource) == FIRST_HEARTBEAT and detectorOf(state, otherThan(new.resource)) != Absent
    | _ => true
  }

  // fraktor-added: conjunction checked at each step.
  val invariant: bool = and {
    warnsOfEveryLongRecordedInterval, historyEndsWithTheRecordedInterval, answersFollowTheDetector,
    removalForgetsTheDetector, bothOverlappingHeartbeatsCount, oneDetectorIsCreatedForAResource,
    aCreationPutsItsTableBack,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/PhiAccrualFailureDetector.scala:170-180
  run intervalAtTwoThirdsOfThePauseWarnsTest = init.then(heartbeat(First))
    .expect(state.first == FIRST_HEARTBEAT and state.warnings == [] and invariant)
    .then(advance(3)).then(heartbeat(First)).expect(state.warnings == [] and invariant)
    .then(advance(4)).then(heartbeat(First))
    .expect(state.warnings == [{ address: First, interval: 4 }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/PhiAccrualFailureDetector.scala:155-159
  run firstHeartbeatAfterAFailureDoesNotWarnTest = init.then(heartbeat(First)).then(advance(14))
    .then(isAvailable(First)).expect(state.answer == Available(false) and invariant)
    .then(heartbeat(First)).expect(state.warnings == [] and state.first == FIRST_HEARTBEAT and invariant)
    .then(isAvailable(First)).expect(state.answer == Available(true) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:60-61
  run warningNamesItsResourceTest = init.then(heartbeat(First)).then(advance(4)).then(heartbeat(Second))
    .expect(state.warnings == [] and invariant)
    .then(advance(4)).then(heartbeat(Second))
    .expect(state.warnings == [{ address: Second, interval: 4 }] and invariant)
    .then(heartbeat(First)).expect(state.warnings == [{ address: First, interval: 8 }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/FailureDetectorRegistrySpec.scala:130-155
  run removedResourceStartsAgainTest = init.then(isMonitoring(First))
    .expect(state.answer == Monitoring(false) and invariant)
    .then(heartbeat(First)).then(advance(3)).then(heartbeat(First)).then(isMonitoring(First))
    .expect(state.answer == Monitoring(true) and invariant)
    .then(remove(First)).then(isMonitoring(First)).expect(state.answer == Monitoring(false) and invariant)
    .then(isAvailable(First)).expect(state.answer == Available(true) and invariant)
    .then(advance(4)).then(heartbeat(First))
    .expect(state.first == FIRST_HEARTBEAT and state.warnings == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:84-90
  run resetForgetsEveryResourceTest = init.then(heartbeat(First)).then(heartbeat(Second)).then(advance(4))
    .then(reset).expect(state == initial and invariant)
    .then(heartbeat(Second)).expect(state.second == FIRST_HEARTBEAT and state.warnings == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:46-67
  run overlappingFirstHeartbeatsShareADetectorTest = init.then(heartbeatsOverlap(First))
    .expect(state.first == Monitored({ oldest: 5, latest: 0, age: 0 }) and state.warnings == [] and invariant)
    .expect(state.created == 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/PhiAccrualFailureDetector.scala:145-166
  run overlappingHeartbeatsBothCountTest = init.then(heartbeat(First)).then(advance(4)).then(heartbeatsOverlap(First))
    .expect(state.first == Monitored({ oldest: 4, latest: 0, age: 0 }) and invariant)
    .expect(state.warnings == [{ address: First, interval: 4 }, { address: First, interval: 4 }])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:72-82
  run removalWinsOverAHeartbeatTest = init.then(heartbeat(First)).then(advance(4)).then(removeOverlapsHeartbeat(First))
    .expect(state.first == Absent and state.warnings == [{ address: First, interval: 4 }] and invariant)
    .then(isMonitoring(First)).expect(state.answer == Monitoring(false) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/DefaultFailureDetectorRegistry.scala:52-66
  run creationUndoesAnOverlappingRemovalTest = init.then(heartbeat(First)).then(advance(3))
    .then(removeOverlapsCreation(Second))
    .expect(state.first == Monitored({ oldest: 3, latest: 5, age: 3 }) and state.second == FIRST_HEARTBEAT)
    .expect(state.created == 1 and invariant)
    .then(isMonitoring(First)).expect(state.answer == Monitoring(true) and invariant)

  // fraktor-added: the warning needs more than two thirds of the pause.
  run mutantMissesTheExactIntervalTest = init.then(heartbeat(First)).then(advance(4))
    .then(mutantClaims(Heartbeat({ resource: First }), { ...afterHeartbeat(state, First), warnings: [] }))
    .expect(not(warnsOfEveryLongRecordedInterval))

  // fraktor-added: a shorter interval warns as well.
  run mutantWarnsTooEarlyTest = init.then(heartbeat(First)).then(advance(3))
    .then(mutantClaims(Heartbeat({ resource: First }),
      { ...afterHeartbeat(state, First), warnings: [{ address: First, interval: 3 }] }))
    .expect(not(warnsOfEveryLongRecordedInterval))

  // fraktor-added: an outage warns although its interval stays out of the history.
  run mutantWarnsAfterAFailureTest = init.then(heartbeat(First)).then(advance(14))
    .then(mutantClaims(Heartbeat({ resource: First }),
      { ...afterHeartbeat(state, First), warnings: [{ address: First, interval: 14 }] }))
    .expect(not(warnsOfEveryLongRecordedInterval))

  // fraktor-added: the warning names another resource.
  run mutantNamesAnotherResourceTest = init.then(heartbeat(First)).then(advance(4))
    .then(mutantClaims(Heartbeat({ resource: First }),
      { ...afterHeartbeat(state, First), warnings: [{ address: Second, interval: 4 }] }))
    .expect(not(warnsOfEveryLongRecordedInterval))

  // fraktor-added: an outage enters the history.
  run mutantRecordsTheOutageTest = init.then(heartbeat(First)).then(advance(14))
    .then(mutantClaims(Heartbeat({ resource: First }), { ...afterHeartbeat(state, First),
      first: Monitored({ oldest: 5, latest: 14, age: 0 }), recorded: [{ address: First, interval: 14 }] }))
    .expect(not(warnsOfEveryLongRecordedInterval))

  // fraktor-added: the slower of two overlapping heartbeats overwrites the other.
  run mutantLosesAnOverlappingHeartbeatTest = init.then(heartbeat(First)).then(advance(4))
    .then(mutantClaims(HeartbeatsOverlap({ resource: First }), { ...afterOverlap(state, First),
      first: beaten(state.first), recorded: [{ address: First, interval: 4 }, { address: First, interval: 4 }] }))
    .expect(not(bothOverlappingHeartbeatsCount))

  // fraktor-added: two overlapping first heartbeats each keep a detector, and the last one stays.
  run mutantCreatesTwoDetectorsTest = init
    .then(mutantClaims(HeartbeatsOverlap({ resource: First }), { ...afterOverlap(state, First),
      first: FIRST_HEARTBEAT, recorded: [] }))
    .expect(not(bothOverlappingHeartbeatsCount))

  // fraktor-added: each of two overlapping first heartbeats asks the factory for a detector.
  run mutantAsksTheFactoryTwiceTest = init
    .then(mutantClaims(HeartbeatsOverlap({ resource: First }), { ...afterOverlap(state, First), created: 2 }))
    .expect(not(oneDetectorIsCreatedForAResource))

  // fraktor-added: a removal that overlaps a creation holds.
  run mutantCreationKeepsARemovalTest = init.then(heartbeat(First))
    .then(mutantClaims(RemoveOverlapsCreation({ resource: Second }),
      { ...afterHeartbeat(state, Second), first: Absent }))
    .expect(not(aCreationPutsItsTableBack))

  // fraktor-added: a heartbeat puts a removed detector back.
  run mutantRevivesARemovedDetectorTest = init.then(heartbeat(First)).then(advance(4))
    .then(mutantClaims(RemoveOverlapsHeartbeat({ resource: First }), afterHeartbeat(state, First)))
    .expect(not(removalForgetsTheDetector))

  // fraktor-added: a reset keeps the second resource.
  run mutantResetKeepsAResourceTest = init.then(heartbeat(First)).then(heartbeat(Second))
    .then(mutantClaims(Reset, { ...initial, second: state.second }))
    .expect(not(removalForgetsTheDetector))

  // fraktor-added: a resource without a detector counts as unavailable.
  run mutantUnknownResourceIsUnavailableTest = init
    .then(mutantClaims(IsAvailable({ resource: First }), { ...state, answer: Available(false) }))
    .expect(not(answersFollowTheDetector))
}
