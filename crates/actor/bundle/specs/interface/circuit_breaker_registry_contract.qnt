// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0 CircuitBreakersRegistry.scala:65-100, reference.conf:1454-1493,
// CircuitBreaker.scala:69-70,747-757,804-852 and CircuitBreakerSpec.scala:762-800.
// Slots 0 and 1 use one ActorSystem, slots 2 and 3 use another. Slot 2 has
// the same ID as slot 0. The second system's zero-timeout entry is slot 3.
// circuit_breaker.qnt covers timer races, listener re-entry and half-open
// admission. The chosen settings keep the reset delay fixed, including slot
// 1 where the first backoff already reaches its strict upper bound.

module circuit_breaker_registry {
  type Setting[a] = Inherited | Supplied(a)
  type FailureClass = Direct(str) | Completion(Setting[str])
  type Judgment = DefaultJudgment | CountFailure | CountSuccess
  type Config = {
    maxFailures: int, callMillis: int, resetMillis: int, maxResetMillis: int,
    backoffTenths: int, randomTenths: int, exceptions: Set[str],
  }
  type Entry = { creations: int, phase: str, failures: int, resetRemaining: int }
  type Report = {
    key: int, kind: str, judgment: Judgment, returned: str,
    succeeded: bool, failed: bool, timedOut: bool, config: Config,
    dueResets: Set[int], durationNanos: int, durationMillis: int,
  }
  type Registry = {
    entries: int -> Entry, last: Report, pending: int, dropped: bool,
    firstClockInstalled: bool, firstClockFailureRetained: bool,
  }

  var registry: Registry

  pure def resolveSetting(named: Setting[a], default: Setting[a], reference: a): a =
    match named {
      | Supplied(value) => value
      | Inherited => match default {
        | Supplied(value) => value
        | Inherited => reference
      }
    }

  pure def wholeMillis(nanos: int): int = nanos / 1000000

  pure def millisRepresentable(nanos: int): bool = wholeMillis(nanos) <= 9223372036854

  pure def normalizeDuration(nanos: int): Setting[int] =
    if (millisRepresentable(nanos)) Supplied(wholeMillis(nanos)) else Inherited

  pure def allowlistClass(error: FailureClass): Setting[str] =
    match error {
      | Direct(name) => Supplied(name)
      | Completion(cause) => cause
    }

  pure def matchesAllowlist(error: FailureClass, names: Set[str]): bool =
    match allowlistClass(error) {
      | Supplied(name) => names.contains(name)
      | Inherited => false
    }

  pure val reference: Config = {
    maxFailures: 10, callMillis: 10000, resetMillis: 15000, maxResetMillis: 3153600000000,
    backoffTenths: 10, randomTenths: 0, exceptions: Set(),
  }
  pure val overriddenDefault: Config = {
    maxFailures: 2, callMillis: 90, resetMillis: 250, maxResetMillis: 500,
    backoffTenths: 20, randomTenths: 2, exceptions: Set("timer-timeout"),
  }

  pure def settings(key: int): Config =
    if (key == 0) {
      {
        maxFailures: resolveSetting(Supplied(1), Supplied(overriddenDefault.maxFailures), reference.maxFailures),
        callMillis: wholeMillis(100750000),
        resetMillis: 200,
        maxResetMillis: resolveSetting(Inherited, Supplied(overriddenDefault.maxResetMillis), reference.maxResetMillis),
        backoffTenths: 10, randomTenths: 0, exceptions: Set("allowed"),
      }
    } else if (key == 1) {
      overriddenDefault
    } else if (key == 3) {
      { ...reference, callMillis: 0, exceptions: Set("allowed") }
    } else {
      reference
    }

  pure def errorClass(kind: str): FailureClass =
    if (kind == "completion") Completion(Supplied("allowed"))
    else if (kind == "no-cause") Completion(Inherited)
    else if (kind == "nested") Completion(Supplied("CompletionException"))
    else if (kind == "timeout") Direct("timer-timeout")
    else if (kind == "deferred-allowed") Direct("allowed")
    else Direct(kind)

  pure def countsAsFailure(kind: str, judgment: Judgment, config: Config): bool =
    if (config.callMillis == 0) kind != "ok"
    else match judgment {
      | DefaultJudgment => kind != "ok" and not(matchesAllowlist(errorClass(kind), config.exceptions))
      | CountFailure => true
      | CountSuccess => false
    }

  pure def afterCall(entry: Entry, failed: bool, config: Config): Entry =
    if (not(failed)) { ...entry, phase: "closed", failures: 0, resetRemaining: 0 }
    else if (entry.phase == "half-open") { ...entry, phase: "open", resetRemaining: config.resetMillis }
    else {
      val failures = entry.failures + 1
      if (failures == config.maxFailures) {
        { ...entry, failures: failures, phase: "open", resetRemaining: config.resetMillis }
      } else { ...entry, failures: failures }
    }

  pure def blankReport(key: int): Report = {
    key: key, kind: "none", judgment: DefaultJudgment, returned: "none",
    succeeded: false, failed: false, timedOut: false, config: settings(key),
    dueResets: Set(), durationNanos: -1, durationMillis: -1,
  }

  pure def settled(r: Registry, key: int, kind: str, judgment: Judgment): Registry = {
    val entry = r.entries.get(key)
    val config = settings(key)
    val report = { ...blankReport(key), kind: kind, judgment: judgment }
    if (entry.phase == "open") { ...r, last: { ...report, returned: "refused" } }
    else {
      val failed = countsAsFailure(kind, judgment, config)
      val timedOut = kind == "timeout"
      val failedBody = kind != "ok" and not(timedOut)
      {
        ...r,
        entries: r.entries.set(key, afterCall(entry, failed, config)),
        last: {
          ...report, returned: if (timedOut) "timeout" else if (failedBody) "failed" else "ok",
          succeeded: not(failed),
          failed: failedBody and (config.callMillis == 0 or not(matchesAllowlist(errorClass(kind), config.exceptions))),
          timedOut: timedOut,
        },
      }
    }
  }

  pure val breakerKeys = Set(0, 1, 2, 3)
  pure val missingClock = "MissingMonotonicClock: identified circuit breakers require a monotonic clock"
  pure val lastFiniteInput = 9223372036854999999
  pure val firstOverflowInput = 9223372036855000000

  pure def afterElapsed(entry: Entry, elapsed: int): Entry =
    if (entry.phase != "open") entry
    else if (entry.resetRemaining <= elapsed) { ...entry, phase: "half-open", resetRemaining: 0 }
    else { ...entry, resetRemaining: entry.resetRemaining - elapsed }

  pure def elapsedForSystem(r: Registry, key: int, elapsed: int): Registry = {
    val due = breakerKeys.filter(member => {
      val entry = r.entries.get(member)
      member / 2 == key / 2 and entry.phase == "open" and entry.resetRemaining <= elapsed
    })
    val entries = breakerKeys.mapBy(member => {
      val entry = r.entries.get(member)
      if (member / 2 == key / 2) afterElapsed(entry, elapsed) else entry
    })
    { ...r, entries: entries, last: { ...blankReport(key), dueResets: due } }
  }

  action start(firstClockInstalled: bool): bool = registry' = {
    entries: breakerKeys.mapBy(_ => { creations: 0, phase: "closed", failures: 0, resetRemaining: 0 }),
    last: blankReport(0), pending: -1, dropped: false,
    firstClockInstalled: firstClockInstalled, firstClockFailureRetained: false,
  }

  action init = {
    nondet clockInstalled = Set(false, true).oneOf()
    start(clockInstalled)
  }

  action lookup(key: int): bool = {
    val old = registry.entries.get(key)
    val report = { ...blankReport(key), kind: "lookup" }
    if (old.creations == 0 and key < 2 and not(registry.firstClockInstalled)) {
      registry' = { ...registry, last: { ...report, returned: missingClock } }
    } else {
      val entry = if (old.creations == 0) { creations: old.creations + 1, phase: "closed", failures: 0, resetRemaining: 0 } else old
      registry' = { ...registry, entries: registry.entries.set(key, entry), last: report }
    }
  }

  action installClock(key: int): bool = all {
    key < 2,
    not(registry.firstClockInstalled),
    registry' = { ...registry, firstClockInstalled: true, last: blankReport(key) },
  }

  action call(key: int, kind: str, judgment: Judgment): bool = all {
    registry.entries.get(key).creations > 0,
    registry.pending == -1,
    registry' = settled(registry, key, kind, judgment),
  }

  action advanceClock(key: int, elapsed: int): bool = all {
    registry.entries.get(key).creations > 0,
    registry.pending == -1,
    registry' = elapsedForSystem(registry, key, elapsed),
  }

  action startPending(key: int): bool = all {
    registry.entries.get(key).creations > 0,
    registry.entries.get(key).phase == "closed",
    settings(key).callMillis > 0,
    registry.pending == -1,
    registry' = { ...registry, pending: key, dropped: false, last: blankReport(key) },
  }

  action dropPending: bool = all {
    registry.pending != -1,
    not(registry.dropped),
    registry' = { ...registry, dropped: true, last: blankReport(registry.pending) },
  }

  action finishPending: bool = all {
    registry.pending != -1,
    not(registry.dropped),
    val completed = settled(registry, registry.pending, "deferred-allowed", DefaultJudgment)
    registry' = { ...completed, pending: -1 },
  }

  action fireCallTimeout: bool = all {
    registry.pending != -1,
    val key = registry.pending
    val advanced = elapsedForSystem(registry, key, settings(key).callMillis + 20)
    val completed = settled(advanced, key, "timeout", DefaultJudgment)
    val reported = if (registry.dropped) "none" else completed.last.returned
    val report = { ...completed.last, returned: reported, dueResets: advanced.last.dueResets }
    registry' = { ...completed, last: report, pending: -1, dropped: false },
  }

  action inspectDuration(key: int, nanos: int): bool = {
    val millis = match normalizeDuration(nanos) {
      | Supplied(value) => value
      | Inherited => -1
    }
    registry' = {
      ...registry,
      last: { ...blankReport(key), kind: "duration", durationNanos: nanos, durationMillis: millis },
    }
  }

  action step = {
    nondet key = breakerKeys.oneOf()
    nondet kind = Set("ok", "allowed", "other", "completion", "no-cause", "nested").oneOf()
    nondet judgment = Set(DefaultJudgment, CountFailure, CountSuccess).oneOf()
    nondet nanos = Set(lastFiniteInput, firstOverflowInput).oneOf()
    any {
      lookup(key), installClock(key), call(key, kind, judgment), advanceClock(key, settings(key).resetMillis + 20),
      startPending(key), dropPending, finishPending, fireCallTimeout, inspectDuration(0, nanos),
    }
  }

  val oneInstancePerId = breakerKeys.forall(key => registry.entries.get(key).creations <= 1)

  val allowedDirectFailureCountsAsSuccess = {
    val report = registry.last
    val accepted = report.key == 0 and report.kind == "allowed" and report.judgment == DefaultJudgment and report.returned != "refused"
    accepted implies (report.succeeded and not(report.failed) and registry.entries.get(report.key).phase == "closed")
  }

  val lookupWithClockSucceeds = {
    val report = registry.last
    val lookupAfterClockInstall = report.kind == "lookup" and report.key < 2 and registry.firstClockInstalled
    lookupAfterClockInstall implies (registry.entries.get(report.key).creations > 0 and report.returned != missingClock)
  }

  val customJudgmentApplies = {
    val report = registry.last
    val judged = report.config.callMillis > 0 and report.judgment != DefaultJudgment and report.returned != "refused"
    judged implies (report.succeeded == (report.judgment == CountSuccess))
  }

  val deferredAllowedCountsAsSuccess = {
    val report = registry.last
    val allowedBody = report.kind == "deferred-allowed" and matchesAllowlist(Direct("allowed"), report.config.exceptions)
    allowedBody implies (report.succeeded and not(report.failed) and report.returned == "failed")
  }

  val dueResetsRunTogether = registry.last.dueResets.forall(key => registry.entries.get(key).phase == "half-open")

  val durationBoundaryHolds = {
    val report = registry.last
    all {
      (report.durationNanos == lastFiniteInput) implies report.durationMillis == 9223372036854,
      (report.durationNanos == firstOverflowInput) implies report.durationMillis == -1,
    }
  }

  val invariant = all {
    oneInstancePerId, allowedDirectFailureCountsAsSuccess, lookupWithClockSucceeds,
    customJudgmentApplies, deferredAllowedCountsAsSuccess, dueResetsRunTogether, durationBoundaryHolds,
  }
  val lookupReached = registry.entries.get(0).creations > 0
  val callReached = registry.last.returned == "failed"
  val resetReached = registry.entries.get(0).phase == "half-open"
  val pendingReached = registry.pending == 0
  val dropReached = registry.dropped
  val timeoutReached = registry.last.timedOut

  run durationConversionTest = start(true)
    .then(inspectDuration(0, 100750000))
    .expect(registry.last.durationMillis == 100)
    .then(inspectDuration(0, 9223372036854999999))
    .expect(durationBoundaryHolds)
    .then(inspectDuration(0, 9223372036855000000))
    .expect(durationBoundaryHolds)

  run sameIdSameSystemTest = start(true)
    .then(lookup(0))
    .then(call(0, "other", DefaultJudgment))
    .then(lookup(1))
    .then(lookup(2))
    .then(lookup(0))
    .expect(registry.entries.get(0).phase == "open" and registry.entries.get(1).phase == "closed" and registry.entries.get(2).phase == "closed")
    .then(call(0, "ok", DefaultJudgment))
    .then(advanceClock(0, 220))
    .then(call(0, "allowed", DefaultJudgment))
    .expect(registry.entries.get(0).phase == "closed" and registry.last.succeeded)

  run exceptionAllowlistTest = start(true)
    .then(lookup(0))
    .then(call(0, "allowed", DefaultJudgment))
    .expect(registry.last.succeeded and not(registry.last.failed))
    .then(call(0, "completion", DefaultJudgment))
    .then(call(0, "no-cause", DefaultJudgment))
    .then(advanceClock(0, 220))
    .then(call(0, "nested", DefaultJudgment))
    .then(advanceClock(0, 220))
    .then(call(0, "ok", DefaultJudgment))
    .then(call(0, "allowed", CountFailure))
    .expect(registry.entries.get(0).phase == "open" and not(registry.last.failed))
    .then(lookup(3))
    .then(call(3, "allowed", DefaultJudgment))
    .expect(registry.entries.get(3).failures == 1 and registry.last.failed)

  run droppedCallStillTimesOutTest = start(true)
    .then(lookup(1))
    .then(call(1, "body-timeout", DefaultJudgment))
    .expect(registry.last.failed and registry.entries.get(1).failures == 1)
    .then(startPending(1))
    .then(dropPending)
    .then(fireCallTimeout)
    .expect(registry.last.timedOut and registry.last.succeeded and registry.entries.get(1).failures == 0)
    .then(lookup(0))
    .then(startPending(0))
    .then(fireCallTimeout)
    .expect(registry.last.timedOut and registry.entries.get(0).phase == "open")

  run lookupRecoversAfterClockInstallationTest = start(false)
    .then(lookup(0))
    .expect(registry.last.returned == missingClock and registry.entries.get(0).creations == 0)
    .then(installClock(0))
    .then(lookup(0))
    .expect(lookupWithClockSucceeds)

  run customJudgmentTest = start(true)
    .then(lookup(0))
    .then(call(0, "ok", CountFailure))
    .expect(registry.entries.get(0).phase == "open" and registry.last.returned == "ok" and not(registry.last.succeeded))
    .then(advanceClock(0, 220))
    .then(call(0, "other", CountSuccess))
    .expect(registry.entries.get(0).phase == "closed" and registry.last.returned == "failed" and registry.last.succeeded and registry.last.failed)
    .then(lookup(3))
    .then(call(3, "ok", CountFailure))
    .expect(registry.last.succeeded and not(registry.last.failed))
    .then(call(3, "other", CountSuccess))
    .expect(not(registry.last.succeeded) and registry.last.failed and registry.entries.get(3).failures == 1)

  run deferredAllowedTest = start(true)
    .then(lookup(0))
    .then(startPending(0))
    .then(finishPending)
    .expect(deferredAllowedCountsAsSuccess and registry.entries.get(0).phase == "closed")
    .then(advanceClock(0, 120))
    .expect(not(registry.last.timedOut) and registry.entries.get(0).phase == "closed")

  run sharedClockResetsBothTest = start(true)
    .then(lookup(0))
    .then(lookup(1))
    .then(call(0, "other", DefaultJudgment))
    .then(call(1, "other", DefaultJudgment))
    .then(call(1, "other", DefaultJudgment))
    .then(advanceClock(1, 270))
    .then(lookup(0))
    .expect(registry.entries.get(0).phase == "half-open" and registry.entries.get(1).phase == "half-open")
}
