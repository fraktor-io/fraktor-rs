// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of the log / logWithMarker operators
// (per-event log levels from Attributes with defaults, Off suppression, extract / marker evaluation,
// failure record form, supervision on extract failure, log source selection)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1639-1752 (Log)
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:1756-1870 (LogWithMarker)
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3184-3230
//   - stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowLogSpec.scala:40-192
//   - stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowLogWithMarkerSpec.scala:40-211
//
// Rust-specific abnormal transitions (owner approval 2026-12-10):
//   (1) in-flight: an element pulled but not yet pushed by upstream is never logged before onPush.
//   (2) Drop: downstream cancel with an outstanding pull drops that element unlogged; nothing is logged after stop.
//   (3) Re-entry: completing the stage from onUpstreamFinish must not re-enter onDownstreamFinish and log twice.
module stream_log {
  pure val MAX_ELEM = 3

  pure val OFF = 0
  pure val DEBUG = 1
  pure val INFO = 2
  pure val WARNING = 3
  pure val ERROR = 4

  pure val KIND_ELEMENT = 1
  pure val KIND_UPSTREAM_FINISHED = 2
  pure val KIND_UPSTREAM_FAILED = 3
  pure val KIND_DOWNSTREAM_FINISHED = 4

  pure val FORM_PLAIN = 0
  pure val FORM_ERROR_WITH_CAUSE = 1
  pure val FORM_CAUSE_IN_MESSAGE = 2

  pure val SOURCE_MATERIALIZER = 0
  pure val SOURCE_CUSTOM_ADAPTER = 1

  pure val DECIDER_STOP = 0
  pure val DECIDER_RESUME = 1

  pure val RUNNING = 0
  pure val COMPLETED = 1
  pure val FAILED = 2
  pure val CANCELLED = 3

  pure val BY_NONE = 0
  pure val BY_EXTRACT_FAILURE = 1
  pure val BY_UPSTREAM_FAILURE = 2

  type LogLevels = { onElement: int, onFinish: int, onFailure: int }
  type LogRecord = { kind: int, level: int, form: int, marker: bool, source: int }

  // Ops.scala:1749-1750 — DefaultLogLevels
  pure val DEFAULT_LOG_LEVELS: LogLevels = { onElement: DEBUG, onFinish: DEBUG, onFailure: ERROR }

  // Ops.scala:1718 — isEnabled
  pure def isEnabled(level: int): bool = level != OFF

  pure def levelFor(levels: LogLevels, kind: int): int =
    if (kind == KIND_ELEMENT) levels.onElement
    else if (kind == KIND_UPSTREAM_FAILED) levels.onFailure
    else levels.onFinish

  // Ops.scala:1683-1697 — Error level logs the cause object, other levels inline the cause
  pure def failureForm(level: int): int = if (level == ERROR) FORM_ERROR_WITH_CAUSE else FORM_CAUSE_IN_MESSAGE

  type LogState = {
    levels: LogLevels,
    withMarker: bool,
    source: int,
    decider: int,
    extractThrows: bool,
    records: List[LogRecord],
    elementRecords: int,
    terminationRecords: int,
    recordsAtStop: int,
    extractCalls: int,
    nextElem: int,
    pulled: bool,
    emitted: int,
    resumedSkips: int,
    phase: int,
    failedBy: int,
  }

  var s: LogState

  pure def record(st: LogState, kind: int, form: int): LogState =
    val level = levelFor(st.levels, kind)
    if (not(isEnabled(level))) st
    else
      val r = { kind: kind, level: level, form: form, marker: st.withMarker and kind == KIND_ELEMENT, source: st.source }
      { ...st, records: st.records.append(r),
        elementRecords: if (kind == KIND_ELEMENT) st.elementRecords + 1 else st.elementRecords,
        terminationRecords: if (kind == KIND_ELEMENT) st.terminationRecords else st.terminationRecords + 1 }

  pure def stopStage(st: LogState, phase: int, by: int): LogState =
    { ...st, phase: phase, failedBy: by, pulled: false, recordsAtStop: st.records.length() }

  // Ops.scala:1665-1680 / 1786-1801 — extract (and marker) run only when element logging is enabled
  pure def onPush(st: LogState): LogState =
    if (not(isEnabled(st.levels.onElement))) { ...st, emitted: st.emitted + 1, pulled: false }
    else
      val called = { ...st, extractCalls: st.extractCalls + 1 }
      if (called.extractThrows)
        if (called.decider == DECIDER_STOP) stopStage(called, FAILED, BY_EXTRACT_FAILURE)
        else { ...called, resumedSkips: called.resumedSkips + 1, pulled: true }
      else { ...record(called, KIND_ELEMENT, FORM_PLAIN), emitted: called.emitted + 1, pulled: false }

  pure def initial(levels: LogLevels, withMarker: bool, source: int, decider: int, extractThrows: bool): LogState = {
    levels: levels, withMarker: withMarker, source: source, decider: decider, extractThrows: extractThrows,
    records: List(), elementRecords: 0, terminationRecords: 0, recordsAtStop: 0, extractCalls: 0, nextElem: 1,
    pulled: false, emitted: 0, resumedSkips: 0, phase: RUNNING, failedBy: BY_NONE,
  }

  action initWith(levels: LogLevels, withMarker: bool, source: int, decider: int, extractThrows: bool): bool =
    s' = initial(levels, withMarker, source, decider, extractThrows)

  action init: bool = {
    nondet useDefault = Set(true, false).oneOf()
    nondet el = Set(OFF, DEBUG, WARNING).oneOf()
    nondet fin = Set(OFF, INFO).oneOf()
    nondet failLvl = Set(OFF, DEBUG, ERROR).oneOf()
    nondet withMarker = Set(true, false).oneOf()
    nondet source = Set(SOURCE_MATERIALIZER, SOURCE_CUSTOM_ADAPTER).oneOf()
    nondet decider = Set(DECIDER_STOP, DECIDER_RESUME).oneOf()
    nondet extractThrows = Set(true, false).oneOf()
    initWith(if (useDefault) DEFAULT_LOG_LEVELS else { onElement: el, onFinish: fin, onFailure: failLvl },
             withMarker, source, decider, extractThrows)
  }

  // Ops.scala:1681 — onPull → pull(in)
  action downstreamPull: bool = all {
    s.phase == RUNNING,
    not(s.pulled),
    s' = { ...s, pulled: true },
  }

  action upstreamPush: bool = all {
    s.phase == RUNNING,
    s.pulled,
    s.nextElem <= MAX_ELEM,
    s' = { ...onPush(s), nextElem: s.nextElem + 1 },
  }

  // Ops.scala:1699-1704
  action upstreamFinish: bool = all {
    s.phase == RUNNING,
    s' = stopStage(record(s, KIND_UPSTREAM_FINISHED, FORM_PLAIN), COMPLETED, BY_NONE),
  }

  // Ops.scala:1683-1697
  action upstreamFail: bool = all {
    s.phase == RUNNING,
    s' = stopStage(record(s, KIND_UPSTREAM_FAILED, failureForm(s.levels.onFailure)), FAILED, BY_UPSTREAM_FAILURE),
  }

  // Ops.scala:1706-1716
  action downstreamCancel: bool = all {
    s.phase == RUNNING,
    s' = stopStage(record(s, KIND_DOWNSTREAM_FINISHED, FORM_PLAIN), CANCELLED, BY_NONE),
  }

  action idle: bool = s' = s

  action step: bool = any {
    downstreamPull,
    upstreamPush,
    upstreamFinish,
    upstreamFail,
    downstreamCancel,
    idle,
  }

  // --- Invariants ---
  val recordLevelMatchesConfiguredLevel =
    s.records.indices().forall(i => s.records[i].level == levelFor(s.levels, s.records[i].kind))
  val offLevelProducesNoRecord = s.records.indices().forall(i => isEnabled(s.records[i].level))
  val failureRecordFormFollowsLevel = s.records.indices().forall(i =>
    s.records[i].kind == KIND_UPSTREAM_FAILED implies s.records[i].form == failureForm(s.records[i].level))
  val markerOnlyOnElementRecordsWithMarker = s.records.indices().forall(i =>
    s.records[i].marker == (s.withMarker and s.records[i].kind == KIND_ELEMENT))
  val recordSourceMatchesAdapter = s.records.indices().forall(i => s.records[i].source == s.source)
  val extractNotEvaluatedWhenElementLoggingOff = not(isEnabled(s.levels.onElement)) implies s.extractCalls == 0
  val eachPushedElementLoggedOnce = isEnabled(s.levels.onElement) implies s.elementRecords == s.emitted
  val resumeDeciderNeverFailsOnExtract = s.decider == DECIDER_RESUME implies s.failedBy != BY_EXTRACT_FAILURE
  val atMostOneTerminationRecord = s.terminationRecords <= 1
  val noRecordAfterStop = s.phase != RUNNING implies s.records.length() == s.recordsAtStop

  val invariant = and {
    recordLevelMatchesConfiguredLevel,
    offLevelProducesNoRecord,
    failureRecordFormFollowsLevel,
    markerOnlyOnElementRecordsWithMarker,
    recordSourceMatchesAdapter,
    extractNotEvaluatedWhenElementLoggingOff,
    eachPushedElementLoggedOnce,
    resumeDeciderNeverFailsOnExtract,
    atMostOneTerminationRecord,
    noRecordAfterStop,
  }

  // --- Negative-control bug actions ---
  action bugIgnoreLevelAttributes: bool = all {
    s.phase == RUNNING,
    s.pulled,
    s' = { ...s, records: s.records.append({ kind: KIND_ELEMENT, level: DEBUG, form: FORM_PLAIN,
                                              marker: s.withMarker, source: s.source }),
           elementRecords: s.elementRecords + 1, emitted: s.emitted + 1, pulled: false },
  }

  action bugEvaluateExtractWhenOff: bool = all {
    s.phase == RUNNING,
    s.pulled,
    s' = { ...s, extractCalls: s.extractCalls + 1, emitted: s.emitted + 1, pulled: false },
  }

  action bugErrorFormAtNonErrorLevel: bool = all {
    s.phase == RUNNING,
    s.levels.onFailure != OFF,
    s' = stopStage({ ...s, records: s.records.append({ kind: KIND_UPSTREAM_FAILED, level: s.levels.onFailure,
                                                       form: FORM_ERROR_WITH_CAUSE, marker: false, source: s.source }),
                     terminationRecords: s.terminationRecords + 1 }, FAILED, BY_UPSTREAM_FAILURE),
  }

  // (3) completeStage from onUpstreamFinish re-enters onDownstreamFinish
  action bugReentrantDownstreamFinishRecord: bool = all {
    s.phase == RUNNING,
    isEnabled(s.levels.onFinish),
    s' = stopStage(record(record(s, KIND_UPSTREAM_FINISHED, FORM_PLAIN), KIND_DOWNSTREAM_FINISHED, FORM_PLAIN),
                   COMPLETED, BY_NONE),
  }

  action bugFailOnExtractUnderResume: bool = all {
    s.phase == RUNNING,
    s.pulled,
    s.extractThrows,
    s' = stopStage({ ...s, extractCalls: s.extractCalls + 1 }, FAILED, BY_EXTRACT_FAILURE),
  }

  action bugMarkerOnFinishRecord: bool = all {
    s.phase == RUNNING,
    s.withMarker,
    s' = stopStage({ ...s, records: s.records.append({ kind: KIND_UPSTREAM_FINISHED, level: s.levels.onFinish,
                                                       form: FORM_PLAIN, marker: true, source: s.source }),
                     terminationRecords: s.terminationRecords + 1 }, COMPLETED, BY_NONE),
  }

  // (2) a record is emitted after the stage stopped
  action bugRecordAfterCancel: bool = all {
    s.phase == CANCELLED,
    s' = { ...s, records: s.records.append({ kind: KIND_ELEMENT, level: s.levels.onElement, form: FORM_PLAIN,
                                              marker: s.withMarker, source: s.source }) },
  }

  // the custom LoggingAdapter is ignored in favour of the materializer logger
  action bugIgnoreCustomAdapter: bool = all {
    s.phase == RUNNING,
    s.pulled,
    s.source == SOURCE_CUSTOM_ADAPTER,
    isEnabled(s.levels.onElement),
    s' = { ...s, records: s.records.append({ kind: KIND_ELEMENT, level: s.levels.onElement, form: FORM_PLAIN,
                                              marker: s.withMarker, source: SOURCE_MATERIALIZER }),
           elementRecords: s.elementRecords + 1, emitted: s.emitted + 1, pulled: false },
  }

  action mutantStep: bool = any { step, bugReentrantDownstreamFinishRecord }

  pure val ATTR_LEVELS: LogLevels = { onElement: WARNING, onFinish: INFO, onFailure: DEBUG }
  pure val ELEMENT_OFF_LEVELS: LogLevels = { onElement: OFF, onFinish: DEBUG, onFailure: DEBUG }

  // --- Positive witness runs ---
  run defaultLevelsDebugEachElementThenFinishTest =
    initWith(DEFAULT_LOG_LEVELS, false, SOURCE_MATERIALIZER, DECIDER_STOP, false)
      .then(downstreamPull).then(upstreamPush)
      .then(downstreamPull).then(upstreamPush)
      .then(upstreamFinish)
      .expect(and { invariant, s.elementRecords == 2, s.emitted == 2,
                    s.records[2] == { kind: KIND_UPSTREAM_FINISHED, level: DEBUG, form: FORM_PLAIN, marker: false,
                                      source: SOURCE_MATERIALIZER } })

  run disabledElementLoggingSkipsExtractTest =
    initWith(ELEMENT_OFF_LEVELS, true, SOURCE_MATERIALIZER, DECIDER_STOP, true)
      .then(downstreamPull).then(upstreamPush)
      .then(downstreamPull).then(upstreamPush)
      .then(upstreamFinish)
      .expect(and { invariant, s.extractCalls == 0, s.emitted == 2, s.records.length() == 1, s.phase == COMPLETED })

  run plainLogDisabledElementTest =
    initWith(ELEMENT_OFF_LEVELS, false, SOURCE_MATERIALIZER, DECIDER_STOP, false)
      .then(downstreamPull).then(upstreamPush).then(upstreamFinish)
      .expect(and { invariant, s.extractCalls == 0, s.emitted == 1, s.phase == COMPLETED })

  run plainLogAttributeLevelsTest =
    initWith(ATTR_LEVELS, false, SOURCE_MATERIALIZER, DECIDER_STOP, false)
      .then(downstreamPull).then(upstreamPush).then(upstreamFinish)
      .expect(and { invariant, s.records[0].level == WARNING, s.records[1].level == INFO })

  run attributeLevelsAndMarkerTest =
    initWith(ATTR_LEVELS, true, SOURCE_MATERIALIZER, DECIDER_STOP, false)
      .then(downstreamPull).then(upstreamPush)
      .then(upstreamFinish)
      .expect(and { invariant,
                    s.records[0] == { kind: KIND_ELEMENT, level: WARNING, form: FORM_PLAIN, marker: true,
                                      source: SOURCE_MATERIALIZER },
                    s.records[1].level == INFO, not(s.records[1].marker) })

  run upstreamFailureErrorLevelLogsCauseTest =
    initWith(DEFAULT_LOG_LEVELS, false, SOURCE_MATERIALIZER, DECIDER_STOP, false)
      .then(upstreamFail)
      .expect(and { invariant, s.records[0].form == FORM_ERROR_WITH_CAUSE, s.records[0].level == ERROR })
      .then(initWith(ATTR_LEVELS, false, SOURCE_MATERIALIZER, DECIDER_STOP, false))
      .then(upstreamFail)
      .expect(and { invariant, s.records[0].form == FORM_CAUSE_IN_MESSAGE, s.records[0].level == DEBUG })

  run customAdapterIsRecordSourceTest =
    initWith(DEFAULT_LOG_LEVELS, false, SOURCE_CUSTOM_ADAPTER, DECIDER_STOP, false)
      .then(downstreamPull).then(upstreamPush)
      .then(upstreamFinish)
      .expect(and { invariant, s.records.indices().forall(i => s.records[i].source == SOURCE_CUSTOM_ADAPTER) })

  run extractFailureResumeSkipsEveryElementTest =
    initWith(DEFAULT_LOG_LEVELS, false, SOURCE_MATERIALIZER, DECIDER_RESUME, true)
      .then(downstreamPull)
      .then(upstreamPush).then(upstreamPush).then(upstreamPush)
      .then(upstreamFinish)
      .expect(and { invariant, s.emitted == 0, s.resumedSkips == 3, s.phase == COMPLETED })

  run extractFailureStopFailsStageTest =
    initWith(DEFAULT_LOG_LEVELS, false, SOURCE_MATERIALIZER, DECIDER_STOP, true)
      .then(downstreamPull).then(upstreamPush)
      .expect(and { invariant, s.phase == FAILED, s.failedBy == BY_EXTRACT_FAILURE, s.records == [] })

  run downstreamCancelLogsOnceAndDropsPendingTest =
    initWith(DEFAULT_LOG_LEVELS, false, SOURCE_MATERIALIZER, DECIDER_STOP, false)
      .then(downstreamPull)
      .then(downstreamCancel)
      .expect(and { invariant, s.phase == CANCELLED, s.terminationRecords == 1, s.elementRecords == 0,
                    s.records[0].kind == KIND_DOWNSTREAM_FINISHED })

  // --- Negative-control runs ---
  run bugIgnoreLevelAttributesTest =
    initWith(ATTR_LEVELS, false, SOURCE_MATERIALIZER, DECIDER_STOP, false)
      .then(downstreamPull)
      .then(bugIgnoreLevelAttributes)
      .expect(not(recordLevelMatchesConfiguredLevel) and not(invariant))

  run bugEvaluateExtractWhenOffTest =
    initWith(ELEMENT_OFF_LEVELS, false, SOURCE_MATERIALIZER, DECIDER_STOP, false)
      .then(downstreamPull)
      .then(bugEvaluateExtractWhenOff)
      .expect(not(extractNotEvaluatedWhenElementLoggingOff) and not(invariant))

  run bugErrorFormAtNonErrorLevelTest =
    initWith(ATTR_LEVELS, false, SOURCE_MATERIALIZER, DECIDER_STOP, false)
      .then(bugErrorFormAtNonErrorLevel)
      .expect(not(failureRecordFormFollowsLevel) and not(invariant))

  run bugReentrantDownstreamFinishRecordTest =
    initWith(DEFAULT_LOG_LEVELS, false, SOURCE_MATERIALIZER, DECIDER_STOP, false)
      .then(bugReentrantDownstreamFinishRecord)
      .expect(not(atMostOneTerminationRecord) and not(invariant))

  run bugFailOnExtractUnderResumeTest =
    initWith(DEFAULT_LOG_LEVELS, false, SOURCE_MATERIALIZER, DECIDER_RESUME, true)
      .then(downstreamPull)
      .then(bugFailOnExtractUnderResume)
      .expect(not(resumeDeciderNeverFailsOnExtract) and not(invariant))

  run bugMarkerOnFinishRecordTest =
    initWith(DEFAULT_LOG_LEVELS, true, SOURCE_MATERIALIZER, DECIDER_STOP, false)
      .then(bugMarkerOnFinishRecord)
      .expect(not(markerOnlyOnElementRecordsWithMarker) and not(invariant))

  run bugIgnoreCustomAdapterTest =
    initWith(DEFAULT_LOG_LEVELS, false, SOURCE_CUSTOM_ADAPTER, DECIDER_STOP, false)
      .then(downstreamPull)
      .then(bugIgnoreCustomAdapter)
      .expect(not(recordSourceMatchesAdapter) and not(invariant))

  run bugRecordAfterCancelTest =
    initWith(DEFAULT_LOG_LEVELS, false, SOURCE_MATERIALIZER, DECIDER_STOP, false)
      .then(downstreamCancel)
      .then(bugRecordAfterCancel)
      .expect(not(noRecordAfterStop) and not(invariant))
}
