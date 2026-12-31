// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A lease as a caller sees it: its timeouts, its lookup by name, its life, and the health check.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: coordination/src/main/scala/org/apache/pekko/coordination/lease/TimeoutSettings.scala:21-31, coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:59-120, coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/Lease.scala:21-63, coordination/src/main/scala/org/apache/pekko/coordination/lease/LeaseHealthCheck.scala:47-90
// spec: coordination/src/test/scala/org/apache/pekko/coordination/lease/TimeoutSettingsSpec.scala:28-63, coordination/src/test/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProviderSpec.scala:79-137, coordination/src/test/scala/org/apache/pekko/coordination/lease/LeaseHealthCheckSpec.scala:51-95
// Differences: `lease-class` is a registered name and not the name of a class. Pekko refuses a lookup of a lease from
// inside its own creation (`computeIfAbsent`, LeaseProvider.scala:65-66), and so does the port when the execution host or
// the boundary of the system names the caller. When neither does, as on some hosts for `no_std`, that lookup looks the
// same as one of another caller, which has to wait. So it waits for itself and never returns (2027-01-01, #3938). The
// difference is open until #2741 (docs/pekko-differences/3938-no-std-lease-reentry.yaml). No action of this model looks
// a lease up from inside its creation. `lease_construction_boundary.qnt` has both cases.
//
// CAUTION: Pekko creates the class that `lease-class` names by reflection (DynamicAccess), which Rust does not
// have. The program registers each implementation by name and gives its settings as typed values. An
// unregistered name fails as a class that cannot be loaded does, and a class name of Pekko is not translated
// (2026-12-27, #884).
// See docs/pekko-differences/884-lease-registered-name.yaml.
module lease_contract {
  // fraktor-added: one second. The model counts nanoseconds, as a `FiniteDuration` does.
  pure val SECOND = 1000000000

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/resources/reference.conf:13
  pure val DEFAULT_TIMEOUT = 120 * SECOND

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/resources/reference.conf:16
  pure val DEFAULT_INTERVAL = 12 * SECOND

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/resources/reference.conf:20
  pure val DEFAULT_OPERATION_TIMEOUT = 5 * SECOND

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/TimeoutSettings.scala:26
  pure val LEAST_DERIVED_INTERVAL = 5 * SECOND

  // fraktor-added: the values of `heartbeat-timeout`: those of the specs, zero, an odd one, and both sides of the least
  // timeout whose derived interval is short enough.
  pure val TIMEOUTS: Set[Setting] = Set(
    Omitted, Given(0), Given(3), Given(10 * SECOND + 1), Given(10 * SECOND + 2),
    Given(40 * SECOND), Given(100 * SECOND))

  // fraktor-added: the values of `heartbeat-interval`: those of the specs, zero, and both sides of a half.
  pure val INTERVALS: Set[Interval] = Set(
    IntervalOmitted, EmptyText, Every(0), Every(1), Every(20 * SECOND),
    Every(50 * SECOND - 1), Every(50 * SECOND))

  // fraktor-added: the sections that a lookup may name.
  pure val SECTIONS: Set[Section] = Set(
    LeaseA, LeaseB, Defaults, NoLeaseClass, UnknownLeaseClass, SlowHeartbeat, FailingLease, NoSection)

  // fraktor-added: two owners.
  pure val OWNERS: Set[Owner] = Set(Owner1, Owner2)

  // fraktor-added: every key a lookup may have.
  pure val KEYS: Set[Key] = tuples(Set(Name1, Name2), SECTIONS, OWNERS)
    .map(((n, s, o)) => { leaseName: n, section: s, owner: o })

  // fraktor-added: what one call of `acquire` of the health check may end with.
  pure val ENDS: Set[AcquireEnd] = Set(Free, Conflict, LeaseFails, AskTimesOut, AnythingFails)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/TimeoutSettings.scala:23
  type Setting = Omitted | Given(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/TimeoutSettings.scala:24-28
  type Interval = IntervalOmitted | EmptyText | Every(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/TimeoutSettings.scala:29-30
  type TimeoutAnswer = NotRead | HalfOrMore | Timeouts({ interval: int, timeout: int, operation: int })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/test/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProviderSpec.scala:42-73
  type Section =
    LeaseA | LeaseB | Defaults | NoLeaseClass | UnknownLeaseClass | SlowHeartbeat | FailingLease | NoSection

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:40
  type LeaseName = Name1 | Name2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:40
  type Owner = Owner1 | Owner2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:40
  type Key = { leaseName: LeaseName, section: Section, owner: Owner }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/test/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProviderSpec.scala:81-135
  type LookupAnswer =
    NoLookup | Found(int) | SectionMissing | HeartbeatRefused | LeaseClassEmpty | LeaseClassUnknown | LeaseFailed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/Lease.scala:23-39
  type Holder = Nobody | HeldBy(Owner)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/Lease.scala:39
  type AcquireAnswer = NoAcquire | Acquired | Taken

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/test/scala/org/apache/pekko/coordination/lease/LeaseHealthCheckSpec.scala:78-94
  type AcquireEnd = Free | Conflict | LeaseFails | AskTimesOut | AnythingFails

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/LeaseHealthCheck.scala:64
  type HealthAnswer = NotChecked | Healthy | Unhealthy

  // fraktor-added: one record. `made` counts the leases that factories made, `errors` the logged errors, `watched` says
  // whether the holder passed a callback, `lost` counts its calls.
  type State = {
    timeouts: TimeoutAnswer,
    slots: Key -> int,
    lookup: LookupAnswer,
    made: int,
    errors: int,
    factoryWorks: bool,
    holder: Holder,
    watched: bool,
    acquired: AcquireAnswer,
    lost: int,
    passed: bool,
    health: HealthAnswer,
    acquires: int,
    releases: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:47
  pure val initial: State = {
    timeouts: NotRead,
    slots: Map(),
    lookup: NoLookup,
    made: 0,
    errors: 0,
    factoryWorks: false,
    holder: Nobody,
    watched: false,
    acquired: NoAcquire,
    lost: 0,
    passed: false,
    health: NotChecked,
    acquires: 0,
    releases: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:68-70
  pure def orDefault(setting: Setting, default: int): int =
    match setting {
      | Omitted => default
      | Given(value) => value
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/TimeoutSettings.scala:26
  pure def derivedInterval(timeout: int): int =
    if (timeout / 10 > LEAST_DERIVED_INTERVAL) timeout / 10 else LEAST_DERIVED_INTERVAL

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/TimeoutSettings.scala:24-28
  pure def intervalFor(interval: Interval, timeout: int): int =
    match interval {
      | IntervalOmitted => DEFAULT_INTERVAL
      | EmptyText => derivedInterval(timeout)
      | Every(value) => value
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/TimeoutSettings.scala:22-31
  pure def timeoutsOf(timeout: Setting, interval: Interval, operation: Setting): TimeoutAnswer = {
    val wholeTimeout = orDefault(timeout, DEFAULT_TIMEOUT)
    val chosen = intervalFor(interval, wholeTimeout)
    if (chosen < wholeTimeout / 2)
      Timeouts({
        interval: chosen, timeout: wholeTimeout, operation: orDefault(operation, DEFAULT_OPERATION_TIMEOUT)
      })
    else HalfOrMore
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:83-95
  pure def makesLease(s: State, section: Section): bool =
    section.in(Set(LeaseA, LeaseB, Defaults)) or (section == FailingLease and s.factoryWorks)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:106-116
  pure def failureOf(section: Section): LookupAnswer =
    if (section == NoSection) SectionMissing
    else if (section == SlowHeartbeat) HeartbeatRefused
    else if (section == NoLeaseClass) LeaseClassEmpty
    else if (section == UnknownLeaseClass) LeaseClassUnknown
    else LeaseFailed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:83-95
  pure def isLogged(section: Section): bool = section.in(Set(UnknownLeaseClass, FailingLease))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:63-97
  pure def afterLookup(s: State, key: Key): State =
    if (s.slots.keys().contains(key))
      { ...s, lookup: Found(s.slots.get(key)) }
    else if (makesLease(s, key.section))
      {
        ...s,
        slots: s.slots.put(key, s.made + 1),
        made: s.made + 1,
        lookup: Found(s.made + 1),
      }
    else
      {
        ...s,
        lookup: failureOf(key.section),
        errors: if (isLogged(key.section)) s.errors + 1 else s.errors,
      }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/Lease.scala:23-48
  pure def afterAcquire(s: State, owner: Owner, watches: bool): State =
    if (s.holder == Nobody or s.holder == HeldBy(owner))
      { ...s, holder: HeldBy(owner), watched: watches, acquired: Acquired }
    else { ...s, acquired: Taken }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/LeaseHealthCheck.scala:64-88
  pure def afterCheck(s: State, end: AcquireEnd): State =
    if (s.passed) { ...s, health: Healthy }
    else if (end == Free)
      { ...s, passed: true, health: Healthy, acquires: s.acquires + 1, releases: s.releases + 1 }
    else if (end == Conflict) { ...s, passed: true, health: Healthy, acquires: s.acquires + 1 }
    else { ...s, health: Unhealthy, acquires: s.acquires + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:47
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/TimeoutSettings.scala:22-31
  action readTimeouts: bool = {
    nondet timeout = TIMEOUTS.oneOf()
    nondet interval = INTERVALS.oneOf()
    nondet operation = Set(Omitted, Given(2 * SECOND)).oneOf()
    state' = { ...state, timeouts: timeoutsOf(timeout, interval, operation) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:59-97
  action getLease: bool = {
    nondet key = KEYS.oneOf()
    state' = afterLookup(state, key)
  }

  // fraktor-added: from here on the factory of `FailingLease` makes leases, so that a failed lookup can be repeated.
  action repairFactory: bool = all {
    not(state.factoryWorks),
    state' = { ...state, factoryWorks: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/Lease.scala:39
  action acquire: bool = {
    nondet owner = OWNERS.oneOf()
    state' = afterAcquire(state, owner, false)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/Lease.scala:48
  action acquireWithCallback: bool = {
    nondet owner = OWNERS.oneOf()
    state' = afterAcquire(state, owner, true)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/Lease.scala:53
  action release: bool = all {
    state.holder != Nobody,
    state' = { ...state, holder: Nobody, watched: false },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/Lease.scala:41-48
  action loseLease: bool = all {
    state.holder != Nobody,
    state' = {
      ...state,
      holder: Nobody,
      watched: false,
      lost: if (state.watched) state.lost + 1 else state.lost,
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/LeaseHealthCheck.scala:64-88
  action checkHealth: bool = {
    nondet end = ENDS.oneOf()
    state' = afterCheck(state, end)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    readTimeouts,
    getLease,
    repairFactory,
    acquire,
    acquireWithCallback,
    release,
    loseLease,
    checkHealth,
  }

  // fraktor-added: negative control, an interval of exactly half the timeout passes.
  action mutantHalfPasses: bool = all {
    state.timeouts == NotRead,
    state' = {
      ...state,
      timeouts: Timeouts({
        interval: 50 * SECOND, timeout: 100 * SECOND, operation: DEFAULT_OPERATION_TIMEOUT
      })
    },
  }

  // fraktor-added: negative control, an owner gets the lease of the other one.
  action mutantSharesOwners: bool = all {
    state.slots.keys().contains({ leaseName: Name1, section: LeaseA, owner: Owner1 }),
    not(state.slots.keys().contains({ leaseName: Name1, section: LeaseA, owner: Owner2 })),
    state' = {
      ...state,
      slots: state.slots.put(
        { leaseName: Name1, section: LeaseA, owner: Owner2 },
        state.slots.get({ leaseName: Name1, section: LeaseA, owner: Owner1 })),
      lookup: Found(1),
    },
  }

  // fraktor-added: negative control, a lookup returns the failure of an earlier one although the factory works now.
  action mutantKeepsFailure: bool = all {
    state.lookup == LeaseFailed,
    state' = { ...state, factoryWorks: true, lookup: LeaseFailed, errors: state.errors + 1 },
  }

  // fraktor-added: negative control, an unknown lease class is not logged.
  action mutantSilentFailure: bool = state' = { ...state, lookup: LeaseClassUnknown }

  // fraktor-added: negative control, a health check that passed acquires the lease again.
  action mutantChecksAgain: bool = all {
    state.passed,
    state' = { ...state, health: Healthy, acquires: state.acquires + 1 },
  }

  // fraktor-added: negative control, a health check keeps the lease that it acquired.
  action mutantKeepsLease: bool = all {
    not(state.passed),
    state' = { ...state, passed: true, health: Healthy, acquires: state.acquires + 1 },
  }

  // fraktor-added: negative control, a lost lease is not reported.
  action mutantSilentLoss: bool = all {
    state.watched,
    state' = { ...state, holder: Nobody, watched: false },
  }

  // fraktor-added: a lookup of the first lease.
  action getFirstLease: bool =
    state' = afterLookup(state, { leaseName: Name1, section: LeaseA, owner: Owner1 })

  // fraktor-added: a lookup of the lease whose factory fails.
  action getFailingLease: bool =
    state' = afterLookup(state, { leaseName: Name1, section: FailingLease, owner: Owner1 })

  // fraktor-added: a health check that finds the lease free.
  action checkFreeLease: bool = state' = afterCheck(state, Free)

  // fraktor-added: next-state relation with `mutantHalfPasses`.
  action mutantStepHalfPasses: bool = any { getFirstLease, mutantHalfPasses }

  // fraktor-added: next-state relation with `mutantSharesOwners`.
  action mutantStepSharesOwners: bool = any { getFirstLease, mutantSharesOwners }

  // fraktor-added: next-state relation with `mutantKeepsFailure`.
  action mutantStepKeepsFailure: bool = any { getFailingLease, mutantKeepsFailure }

  // fraktor-added: next-state relation with `mutantSilentFailure`.
  action mutantStepSilentFailure: bool = any { getFirstLease, mutantSilentFailure }

  // fraktor-added: next-state relation with `mutantChecksAgain`.
  action mutantStepChecksAgain: bool = any { checkFreeLease, mutantChecksAgain }

  // fraktor-added: next-state relation with `mutantKeepsLease`.
  action mutantStepKeepsLease: bool = any { getFirstLease, mutantKeepsLease }

  // fraktor-added: next-state relation with `mutantSilentLoss`.
  action mutantStepSilentLoss: bool = any { acquireWithCallback, mutantSilentLoss }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/TimeoutSettings.scala:29
  val intervalIsShort: bool =
    match state.timeouts {
      | Timeouts(t) => 2 * t.interval < t.timeout
      | HalfOrMore => true
      | NotRead => true
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/test/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProviderSpec.scala:105-121
  val oneLeasePerKey: bool = state.slots.keys().forall(a => state.slots.keys().forall(b =>
    a != b implies state.slots.get(a) != state.slots.get(b)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:83-96
  val onlyWorkingSectionsHaveLeases: bool =
    state.slots.keys().forall(k => makesLease(state, k.section))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/Lease.scala:41-48
  val onlyAHolderIsWatched: bool = state.watched implies state.holder != Nobody

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/LeaseHealthCheck.scala:35-43
  val healthCheckGivesItsLeaseBack: bool = and {
    state.releases <= 1,
    state.releases <= state.acquires,
    state.passed implies state.health == Healthy,
    state.health == Healthy implies state.passed,
  }

  // fraktor-added: the promises together.
  val invariant: bool = and {
    intervalIsShort,
    oneLeasePerKey,
    onlyWorkingSectionsHaveLeases,
    onlyAHolderIsWatched,
    healthCheckGivesItsLeaseBack,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/test/scala/org/apache/pekko/coordination/lease/TimeoutSettingsSpec.scala:29-62
  run timeoutSettingsSpecTest = init.then(all {
    assert(timeoutsOf(Given(100 * SECOND), EmptyText, Given(5 * SECOND)) ==
      Timeouts({ interval: 10 * SECOND, timeout: 100 * SECOND, operation: 5 * SECOND })),
    assert(timeoutsOf(Given(40 * SECOND), EmptyText, Given(5 * SECOND)) ==
      Timeouts({ interval: 5 * SECOND, timeout: 40 * SECOND, operation: 5 * SECOND })),
    assert(timeoutsOf(Given(100 * SECOND), Every(20 * SECOND), Given(5 * SECOND)) ==
      Timeouts({ interval: 20 * SECOND, timeout: 100 * SECOND, operation: 5 * SECOND })),
    assert(timeoutsOf(Given(100 * SECOND), Every(50 * SECOND), Given(5 * SECOND)) == HalfOrMore),
    assert(timeoutsOf(Omitted, IntervalOmitted, Omitted) ==
      Timeouts({ interval: 12 * SECOND, timeout: 120 * SECOND, operation: 5 * SECOND })),
    state' = state,
  }).expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/test/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProviderSpec.scala:105-121
  run sameKeySameLeaseTest = init
    .then(getFirstLease).then(getFirstLease).expect(state.lookup == Found(1) and state.made == 1)
    .then(state' = afterLookup(state, { leaseName: Name2, section: LeaseA, owner: Owner1 }))
    .expect(state.lookup == Found(2))
    .then(state' = afterLookup(state, { leaseName: Name1, section: LeaseA, owner: Owner2 }))
    .expect(state.lookup == Found(3) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/test/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProviderSpec.scala:123-135
  run failedLookupTest = init
    .then(state' = afterLookup(state, { leaseName: Name1, section: NoLeaseClass, owner: Owner1 }))
    .expect(state.lookup == LeaseClassEmpty and state.errors == 0)
    .then(state' = afterLookup(state, { leaseName: Name1, section: UnknownLeaseClass, owner: Owner1 }))
    .expect(state.lookup == LeaseClassUnknown and state.errors == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/LeaseProvider.scala:83-96
  run failureIsNotKeptTest = init
    .then(getFailingLease).expect(state.lookup == LeaseFailed and state.errors == 1)
    .then(repairFactory).then(getFailingLease).expect(state.lookup == Found(1) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/Lease.scala:23-61
  run lostLeaseTest = init
    .then(state' = afterAcquire(state, Owner1, true))
    .then(state' = afterAcquire(state, Owner2, false)).expect(state.acquired == Taken)
    .then(loseLease).expect(state.lost == 1 and state.holder == Nobody)
    .then(state' = afterAcquire(state, Owner2, false)).expect(state.acquired == Acquired and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f coordination/src/test/scala/org/apache/pekko/coordination/lease/LeaseHealthCheckSpec.scala:52-94
  run healthCheckSpecTest = init
    .then(state' = afterCheck(state, LeaseFails)).expect(state.health == Unhealthy and state.acquires == 1)
    .then(checkFreeLease).expect(state.health == Healthy and state.releases == 1 and state.acquires == 2)
    .then(checkFreeLease).expect(state.health == Healthy and state.acquires == 2 and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantHalfPassesTest = init.then(mutantHalfPasses).expect(not(intervalIsShort))

  // fraktor-added: the negative control breaks the invariant.
  run mutantSharesOwnersTest = init
    .then(getFirstLease).then(mutantSharesOwners).expect(not(oneLeasePerKey))
}
