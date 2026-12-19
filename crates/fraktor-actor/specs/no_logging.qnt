// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// no_logging: the no-op LoggingAdapter `NoLogging`, from Apache Pekko v2.0.0
//   actor/src/main/scala/org/apache/pekko/event/Logging.scala:2058-2077
//   actor-tests/src/test/java/org/apache/pekko/japi/JavaAPITestBase.java:27-31
//
// Correspondence with production code (`crates/fraktor-actor-kernel/src/kernel/actor/logging/no_logging.rs`):
//   enabledLevels     | set of LogLevel values for which `NoLogging::is_enabled` returns true
//   publishedCount    | count of LogEvent values observed on an active EventStream
//   formatEvaluations | count of Display/Debug formatting evaluations on log arguments/causes
//   mdcEmpty          | whether `NoLogging::mdc().is_empty()` holds
//
// Levels: 0 Off, 1 Error, 2 Warning, 3 Info, 4 Debug.
//
// `bug` selects a defect for the negative control:
//   "enables_error"  reports Error as enabled
//   "emits_event"    publishes a log event on a log call
//   "formats_args"   evaluates argument/cause formatting on a log call
module no_logging {
  pure val LEVELS: Set[int] = Set(0, 1, 2, 3, 4)

  var enabledLevels: Set[int]
  var publishedCount: int
  var formatEvaluations: int
  var mdcEmpty: bool

  action init: bool = all {
    enabledLevels' = Set(),
    publishedCount' = 0,
    formatEvaluations' = 0,
    mdcEmpty' = true,
  }

  action checkLevelsWith(bug: str): bool = all {
    enabledLevels' = if (bug == "enables_error") Set(1) else Set(),
    publishedCount' = publishedCount,
    formatEvaluations' = formatEvaluations,
    mdcEmpty' = mdcEmpty,
  }

  pure def nextPublished(bug: str, count: int): int =
    if (bug == "emits_event") count + 1 else count

  pure def nextFormatted(bug: str, count: int): int =
    if (bug == "formats_args") count + 1 else count

  action logAtWith(bug: str, _level: int): bool = all {
    enabledLevels' = enabledLevels,
    publishedCount' = nextPublished(bug, publishedCount),
    formatEvaluations' = nextFormatted(bug, formatEvaluations),
    mdcEmpty' = mdcEmpty,
  }

  action logErrorWithCauseWith(bug: str): bool = all {
    enabledLevels' = enabledLevels,
    publishedCount' = nextPublished(bug, publishedCount),
    formatEvaluations' = nextFormatted(bug, formatEvaluations),
    mdcEmpty' = mdcEmpty,
  }

  action logWarningWithCauseWith(bug: str): bool = all {
    enabledLevels' = enabledLevels,
    publishedCount' = nextPublished(bug, publishedCount),
    formatEvaluations' = nextFormatted(bug, formatEvaluations),
    mdcEmpty' = mdcEmpty,
  }

  action checkMdc: bool = all {
    enabledLevels' = enabledLevels,
    publishedCount' = publishedCount,
    formatEvaluations' = formatEvaluations,
    mdcEmpty' = true,
  }

  action step: bool = any {
    checkLevelsWith("none"),
    nondet lvl = LEVELS.oneOf()
    logAtWith("none", lvl),
    logErrorWithCauseWith("none"),
    logWarningWithCauseWith("none"),
    checkMdc,
  }

  val allLevelsDisabled: bool = enabledLevels == Set()
  val zeroNotifications: bool = publishedCount == 0
  val zeroSideEffects: bool = formatEvaluations == 0 and mdcEmpty
  val invariant: bool = allLevelsDisabled and zeroNotifications and zeroSideEffects

  run allLevelsDisabledTest =
    init
      .then(checkLevelsWith("none"))
      .expect(enabledLevels == Set() and invariant)
      .then(checkMdc)
      .expect(mdcEmpty and invariant)

  run logEveryLevelNoOpTest =
    init
      .then(logAtWith("none", 0))
      .then(logAtWith("none", 1))
      .then(logAtWith("none", 2))
      .then(logAtWith("none", 3))
      .then(logAtWith("none", 4))
      .then(logErrorWithCauseWith("none"))
      .then(logWarningWithCauseWith("none"))
      .expect(publishedCount == 0 and formatEvaluations == 0 and invariant)

  run bugEnablesErrorTest =
    init
      .then(checkLevelsWith("enables_error"))
      .expect(not(allLevelsDisabled))

  run bugEmitsEventTest =
    init
      .then(logAtWith("emits_event", 1))
      .expect(not(zeroNotifications))

  run bugFormatsArgsTest =
    init
      .then(logErrorWithCauseWith("formats_args"))
      .expect(not(zeroSideEffects))
}
