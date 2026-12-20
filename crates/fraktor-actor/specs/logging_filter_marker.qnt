// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Clean-room Quint model of the level decisions of the system's logging
// filter and of the marked events a `LogMarkerAdapter` publishes (#1160),
// written solely from Apache Pekko v2.0.0
// `actor/src/main/scala/org/apache/pekko/event/Logging.scala`:
// - `DefaultLoggingFilter` (:1621-1630): `isXEnabled` is `logLevel() >= XLevel`,
//   read from the event stream at each call.
// - `LoggingFilterWithMarker.wrap` and its defaults: the marker variants answer
//   what the plain ones answer.
// - `MarkerLoggingAdapter(bus, logSource, logClass)` (:1758-1759) asks a
//   `DefaultLoggingFilter` on the bus's level; `info(marker, message)`,
//   `info(marker, template, arg1)` (:1908-1920) and
//   `error(marker, cause, message)` (:1773-1774) publish the event with the
//   marker only when the filter enables the level.
// - `ActorSystemImpl` builds `logFilter` once from `pekko.logging-filter` with
//   the system's event stream; fraktor-rs takes the factory from a
//   `LoggingFilterSetup`.
//
// Levels: 0 Off, 1 Error, 2 Warning, 3 Info, 4 Debug. The replay
// (crates/fraktor-actor/tests/logging_filter_marker_mbt_test.rs) observes
// `created`, `accepts`, `acceptsWithMarker` and `published` without `at`.
module logging_filter_marker {
  // "Fixed", or the name of a broken mode: "BugOffByOne" (a level is enabled
  // only below the stream's level), "BugSetupIgnored" (the system never asks
  // its `LoggingFilterSetup`), "BugInfoUnfiltered" (a marked info skips the
  // filter) or "BugErrorDropsMarker" (a marked error loses its marker).
  type Mode = str

  pure val MODE: Mode = "Fixed"

  pure val LEVELS: Set[int] = Set(1, 2, 3, 4)

  // `pekko.loglevel` of reference.conf, the level the system starts with.
  pure val START_LEVEL: int = 3

  // `at` is the stream's level when the event was published; only the
  // invariant reads it.
  type Published = { level: int, marker: str, message: str, at: int }

  var level: int
  var created: int
  var accepts: Set[int]
  var acceptsWithMarker: Set[int]
  var published: List[Published]

  pure def decide(mode: Mode, current: int): Set[int] =
    if (mode == "BugOffByOne") LEVELS.filter(l => l < current) else LEVELS.filter(l => l <= current)

  action initIn(mode: Mode): bool = all {
    level' = START_LEVEL,
    created' = if (mode == "BugSetupIgnored") 0 else 1,
    accepts' = decide(mode, START_LEVEL),
    acceptsWithMarker' = decide(mode, START_LEVEL),
    published' = [],
  }

  action init: bool = initIn(MODE)

  action setLevelIn(mode: Mode, target: int): bool = all {
    level' = target,
    created' = created,
    accepts' = decide(mode, target),
    acceptsWithMarker' = decide(mode, target),
    published' = published,
  }

  action setLevel(target: int): bool = setLevelIn(MODE, target)

  action publishIf(passes: bool, event: Published): bool = all {
    level' = level,
    created' = created,
    accepts' = accepts,
    acceptsWithMarker' = acceptsWithMarker,
    published' = if (passes) published.append(event) else published,
  }

  // `info(LogMarker.Security, "marked info")`.
  action markedInfoIn(mode: Mode): bool =
    publishIf(
      mode == "BugInfoUnfiltered" or acceptsWithMarker.contains(3),
      { level: 3, marker: "SECURITY", message: "marked info", at: level },
    )

  action markedInfo: bool = markedInfoIn(MODE)

  // `info(LogMarker("audit"), "marked {} of {}", 1, "two")`.
  action markedInfoWithArgs: bool =
    publishIf(acceptsWithMarker.contains(3), { level: 3, marker: "audit", message: "marked 1 of two", at: level })

  // `error(LogMarker.Security, cause, "marked error")`.
  action markedErrorIn(mode: Mode): bool =
    publishIf(
      acceptsWithMarker.contains(1),
      { level: 1, marker: if (mode == "BugErrorDropsMarker") "" else "SECURITY", message: "marked error", at: level },
    )

  action markedError: bool = markedErrorIn(MODE)

  action step: bool = any {
    nondet target = Set(0, 1, 2, 3, 4).oneOf()
    setLevel(target),
    markedInfo,
    markedInfoWithArgs,
    markedError,
  }

  // The system's filter is the one its `LoggingFilterSetup` built, once.
  val setupBuildsTheFilter: bool = created == 1

  // Pekko's `DefaultLoggingFilter`: a level is enabled exactly when it is at
  // most the stream's level, with or without a marker.
  val filterFollowsLevel: bool = accepts == LEVELS.filter(l => l <= level) and acceptsWithMarker == accepts

  // Every published event passed the filter at the level of its publication.
  val publishedPassFilter: bool = published.indices().forall(i => published[i].level <= published[i].at)

  // Every published event carries the marker its call named.
  val publishedCarryMarker: bool = published.indices().forall(i => published[i].marker != "")

  val invariant: bool = setupBuildsTheFilter and filterFollowsLevel and publishedPassFilter and publishedCarryMarker

  run levelSweepTest =
    init
      .expect(accepts == Set(1, 2, 3) and created == 1 and invariant)
      .then(setLevel(4))
      .expect(accepts == Set(1, 2, 3, 4) and invariant)
      .then(setLevel(2))
      .expect(accepts == Set(1, 2) and invariant)
      .then(setLevel(1))
      .expect(accepts == Set(1) and invariant)
      .then(setLevel(0))
      .expect(accepts == Set() and acceptsWithMarker == Set() and invariant)

  run markedAtInfoTest =
    init
      .then(markedInfo)
      .then(markedInfoWithArgs)
      .then(markedError)
      .expect(published.length() == 3 and invariant)

  run markedBelowInfoTest =
    init
      .then(setLevel(2))
      .then(markedInfo)
      .then(markedInfoWithArgs)
      .expect(published == [] and invariant)
      .then(markedError)
      .expect(published.length() == 1 and invariant)
      .then(setLevel(0))
      .then(markedError)
      .then(markedInfo)
      .expect(published.length() == 1 and invariant)

  // --- Negative controls (broken modes must violate `invariant`) ---

  run bugOffByOneViolatesInvariantTest =
    initIn("BugOffByOne")
      .expect(not(filterFollowsLevel) and accepts == Set(1, 2))

  run bugSetupIgnoredViolatesInvariantTest =
    initIn("BugSetupIgnored")
      .expect(not(setupBuildsTheFilter))

  run bugInfoUnfilteredViolatesInvariantTest =
    init
      .then(setLevel(2))
      .then(markedInfoIn("BugInfoUnfiltered"))
      .expect(not(publishedPassFilter) and published.length() == 1)

  run bugErrorDropsMarkerViolatesInvariantTest =
    init
      .then(markedErrorIn("BugErrorDropsMarker"))
      .expect(not(publishedCarryMarker))
}
