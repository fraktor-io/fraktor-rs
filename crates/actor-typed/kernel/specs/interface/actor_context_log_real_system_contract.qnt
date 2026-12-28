// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Real-system typed `ActorContext::log()` and `set_logger_name` (#2037),
// modeling Pekko v2.0.0:
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala`
//   (`log`, `setLoggerName`)
// - `actor/src/main/scala/org/apache/pekko/event/Logging.scala`
//   (`DefaultLoggingFilter` over `EventStream.logLevel`)
//
// In fraktor's real system, `KernelActorLogger` consults the system's
// `EventStream::logging_filter()` (defaulting to `Info = 3`) before publishing
// `Error (1)`, `Warn (2)`, `Info (3)`, `Debug (4)`, or typed `Trace (5)`
// (`TraceLogEvent`, #1719). Classic `EventStream` has no `Trace` threshold, so
// `Trace` is enabled iff `Debug` is enabled (`currentStreamLevel == Debug`).
// `Error`, `Warn`, and `Trace` carry an optional failure cause (`Info` and
// `Debug` drop `hasCause`). A custom logger name set via `set_logger_name`
// (including an explicit empty string `""`, distinct from the unset state
// `hasCustomLogger = false`) persists across subsequent messages and `PostStop`.
//
// Scope & check size: one actor, bounded by `max_steps` in
// `quint-verify/actor_context_log_real_system.json`.
module actor_context_log_real_system {
  pure val Off = 0
  pure val Error = 1
  pure val Warn = 2
  pure val Info = 3
  pure val Debug = 4
  pure val Trace = 5

  pure val DefaultLogger = "default"
  pure val CustomLoggers = Set("custom.a", "custom.b", "")
  pure val Markers = Set("", "M")
  pure val TagSets = Set("", "tag1,tag2")
  pure val AllTypedLevels = Set(Error, Warn, Info, Debug, Trace)

  type Entry = { level: int, logger: str, marker: str, hasCause: bool, tags: str, hasSourceThread: bool }

  var streamLevel: int
  var hasCustomLogger: bool
  var customLogger: str
  var actorTags: str
  var hasThread: bool
  var published: List[Entry]
  var alive: bool

  pure def effectiveLogger(hasCustom: bool, custom: str): str =
    if (hasCustom) custom else DefaultLogger

  pure def effectiveTags(tags: str): str = tags

  pure def effectiveSourceThread(present: bool): bool = present

  pure def isClassicLevel(lvl: int): bool =
    lvl >= Error and lvl <= Debug

  pure def toClassicCode(lvl: int): int =
    if (isClassicLevel(lvl)) lvl else Off

  pure def fromClassicCode(code: int): int =
    if (code >= Error and code <= Debug) code else Off

  pure def levelEnabled(lvl: int, currentStreamLevel: int): bool =
    if (currentStreamLevel < Error or currentStreamLevel > Debug) false
    else if (lvl == Trace) currentStreamLevel == Debug
    else lvl >= Error and lvl <= Debug and lvl <= currentStreamLevel

  pure def matchesFilter(eventLevel: int, hasFilter: bool, filterLevel: int): bool =
    not(hasFilter) or eventLevel == filterLevel

  pure def keepsCause(lvl: int): bool =
    lvl == Error or lvl == Warn or lvl == Trace

  action init = all {
    streamLevel' = Info,
    hasCustomLogger' = false,
    customLogger' = "",
    actorTags' = "",
    hasThread' = true,
    published' = [],
    alive' = true,
  }

  action configureTags(tags: str): bool = all {
    alive,
    published.length() == 0,
    actorTags' = tags,
    hasThread' = hasThread,
    streamLevel' = streamLevel,
    hasCustomLogger' = hasCustomLogger,
    customLogger' = customLogger,
    published' = published,
    alive' = alive,
  }

  action setStreamLevel(lvl: int): bool = all {
    lvl >= Off,
    lvl <= Debug,
    streamLevel' = lvl,
    hasCustomLogger' = hasCustomLogger,
    customLogger' = customLogger,
    actorTags' = actorTags,
    hasThread' = hasThread,
    published' = published,
    alive' = alive,
  }

  action setLoggerName(name: str): bool = all {
    alive,
    hasCustomLogger' = true,
    customLogger' = name,
    actorTags' = actorTags,
    hasThread' = hasThread,
    streamLevel' = streamLevel,
    published' = published,
    alive' = alive,
  }

  action logEvent(lvl: int, marker: str, hasCause: bool): bool = all {
    alive,
    lvl >= Error,
    lvl <= Trace,
    val allowed = levelEnabled(lvl, streamLevel)
    val entry = {
      level: lvl,
      logger: effectiveLogger(hasCustomLogger, customLogger),
      marker: marker,
      hasCause: if (keepsCause(lvl)) hasCause else false,
      tags: effectiveTags(actorTags),
      hasSourceThread: effectiveSourceThread(hasThread),
    }
    all {
      published' = if (allowed) published.append(entry) else published,
      streamLevel' = streamLevel,
      hasCustomLogger' = hasCustomLogger,
      customLogger' = customLogger,
      actorTags' = actorTags,
      hasThread' = hasThread,
      alive' = alive,
    },
  }

  // Actor stops and emits an Info log inside `PostStop`.
  action stopAndLog: bool = all {
    alive,
    val allowed = levelEnabled(Info, streamLevel)
    val entry = {
      level: Info,
      logger: effectiveLogger(hasCustomLogger, customLogger),
      marker: "",
      hasCause: false,
      tags: effectiveTags(actorTags),
      hasSourceThread: effectiveSourceThread(hasThread),
    }
    all {
      alive' = false,
      published' = if (allowed) published.append(entry) else published,
      streamLevel' = streamLevel,
      hasCustomLogger' = hasCustomLogger,
      customLogger' = customLogger,
      actorTags' = actorTags,
      hasThread' = hasThread,
    },
  }

  action step = any {
    nondet tags = TagSets.oneOf()
    configureTags(tags),
    nondet lvl = Set(Off, Error, Warn, Info, Debug).oneOf()
    setStreamLevel(lvl),
    nondet name = CustomLoggers.oneOf()
    setLoggerName(name),
    nondet lvl = Set(Error, Warn, Info, Debug, Trace).oneOf()
    nondet marker = Markers.oneOf()
    nondet hasCause = Set(false, true).oneOf()
    logEvent(lvl, marker, hasCause),
    stopAndLog,
  }

  // Pure level laws translated to `tools/lean/product/TypedLogLevel/Proofs.lean` (#1719):
  // - `levelOrderStrict`: strict severity rank order `Off < Error < Warn < Info < Debug < Trace`.
  // - `classicRoundTrip`: classic 4-level bijection (`Error..Debug`), `Off` invalid, `Trace` unmapped.
  // - `traceFilterExact`: `LoggingTestKit.trace` (`matchesFilter(..., true, Trace)`) matches only `Trace`.
  val levelOrderStrict =
    Off < Error and Error < Warn and Warn < Info and Info < Debug and Debug < Trace

  val classicRoundTrip =
    fromClassicCode(Off) == Off
      and toClassicCode(Trace) == Off
      and AllTypedLevels.forall(l =>
        (isClassicLevel(l) implies fromClassicCode(toClassicCode(l)) == l)
          and (not(isClassicLevel(l)) implies toClassicCode(l) == Off)
      )

  val traceFilterExact =
    AllTypedLevels.forall(l =>
      matchesFilter(l, false, Trace)
        and (matchesFilter(l, true, Trace) iff l == Trace)
    )

  // Every published event has a valid typed level (Error..Trace, never Off),
  // never carries a cause on Info/Debug, and uses `DefaultLogger` while no
  // custom logger name has been set.
  val invariant = all {
    levelOrderStrict,
    classicRoundTrip,
    traceFilterExact,
    streamLevel >= Off and streamLevel <= Debug,
    not(hasCustomLogger) implies customLogger == "",
    not(hasCustomLogger) implies published.indices().forall(i => published[i].logger == DefaultLogger),
    published.indices().forall(i =>
      published[i].level >= Error
        and published[i].level <= Trace
        and (keepsCause(published[i].level) or not(published[i].hasCause))
        and published[i].tags == actorTags
        and published[i].hasSourceThread == hasThread
    ),
  }

  run defaultInfoAndFilterTest =
    init
      .then(logEvent(Info, "", true))
      .then(setStreamLevel(Warn))
      .then(logEvent(Info, "", false))
      .then(logEvent(Warn, "", true))
      .then(setStreamLevel(Debug))
      .then(logEvent(Debug, "M", true))
      .expect(
        published.length() == 3
          and not(published[0].hasCause)
          and published[1].hasCause
          and not(published[2].hasCause)
      )

  run setLoggerNamePersistsAcrossMessagesAndPostStopTest =
    init
      .then(logEvent(Info, "", false))
      .then(setLoggerName("custom.a"))
      .then(logEvent(Info, "", false))
      .then(setLoggerName(""))
      .then(logEvent(Info, "", false))
      .then(stopAndLog)
      .expect(
        published.length() == 4
          and published[0].logger == DefaultLogger
          and published[1].logger == "custom.a"
          and published[2].logger == ""
          and published[3].logger == ""
      )

  run tracePublishedAtDebugAndSuppressedBelowTest =
    init
      .then(logEvent(Trace, "", false))
      .then(setStreamLevel(Debug))
      .then(logEvent(Trace, "M", true))
      .then(setStreamLevel(Warn))
      .then(logEvent(Trace, "", false))
      .then(logEvent(Error, "", false))
      .expect(
        published.length() == 2
          and published[0].level == Trace
          and published[0].marker == "M"
          and published[0].hasCause
          and published[1].level == Error
      )

  run mdcTagsAndSourceThreadTest =
    init
      .then(configureTags("tag1,tag2"))
      .then(logEvent(Info, "", false))
      .then(stopAndLog)
      .expect(
        published.length() == 2
          and published[0].tags == "tag1,tag2"
          and published[0].hasSourceThread
          and published[1].tags == "tag1,tag2"
          and published[1].hasSourceThread
      )
}
