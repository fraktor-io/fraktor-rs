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

// The termination message one watcher registers for one target, and what a
// second watch or watchWith for the same target does to it (#1468).
//
// Correspondence with Apache Pekko v2.0.0:
//
// | Model action            | Pekko v2.0.0 source                                   | fraktor-actor                         |
// |-------------------------|-------------------------------------------------------|---------------------------------------|
// | watch / watchWith*      | dungeon/DeathWatch.scala:40-62 (watch, watchWith)     | ActorContext::watch / watch_with      |
// | (second registration)   | dungeon/DeathWatch.scala:126-131 (checkWatchingSame)  | WatchNotice::check_watching_same      |
// | unwatch                 | dungeon/DeathWatch.scala:68-80 (unwatch)              | ActorContext::unwatch                 |
// | stopTarget              | dungeon/DeathWatch.scala:82-124 (receivedTerminated,  | the notice the watcher receives       |
// |                         | watchedActorTerminated)                               |                                       |
//
// checkWatchingSame compares the registered and the requested message with
// `!=`: two custom messages are the same only when they are equal, so First
// and Second, two values of one type in the replay, are different. A
// different request throws IllegalStateException in the watcher, which the
// replay counts as a failure; the registration stays as it was. The default
// supervisor restarts the watcher, and a restart keeps the registration.
//
// `prior` keeps the registration and the failure count before the last
// action, so the invariant can say what each action must have done with them:
// a second request keeps the registration and fails exactly when it differs,
// and stopping the target delivers the notice of the registration it had
// (DeathWatch.scala:100-112, receivedTerminated at 82-94).
//
// Out of scope: watching itself, the user guardian, and the system messages
// (death_watch.qnt models those).
module watch_with_registration {
  type Registration = NotWatching | WatchingPlain | WatchingFirst | WatchingSecond
  type Received = NothingYet | GotTerminated | GotFirst | GotSecond
  type Action = Init | Watch | WatchWithFirst | WatchWithSecond | Unwatch | StopTarget
  type WatchState = { targetAlive: bool, watching: bool, failures: int, received: Received }
  type Prior = { registration: Registration, failures: int }

  var s: WatchState
  var registration: Registration
  var lastAction: Action
  var prior: Prior

  action init: bool = all {
    s' = { targetAlive: true, watching: false, failures: 0, received: NothingYet },
    registration' = NotWatching,
    lastAction' = Init,
    prior' = { registration: NotWatching, failures: 0 },
  }

  action keepPrior: bool = prior' = { registration: registration, failures: s.failures }

  /// checkWatchingSame: `previous != newMessage` throws.
  pure def sameMessage(registered: Registration, requested: Registration): bool = registered == requested

  /// The comparison before the #1468 fix, which took First and Second, two
  /// values of one type, for the same message. Only the negative control
  /// `bugAcceptsAnotherValueTest` uses it.
  pure def sameMessageByTypeOnly(registered: Registration, requested: Registration): bool =
    sameMessage(registered, requested)
      or (registered == WatchingFirst and requested == WatchingSecond)
      or (registered == WatchingSecond and requested == WatchingFirst)

  action requestJudged(same: bool, requested: Registration, label: Action): bool = all {
    s.targetAlive,
    if (registration == NotWatching) all {
      registration' = requested,
      s' = { ...s, watching: true },
    } else if (same) all {
      registration' = registration,
      s' = s,
    } else all {
      registration' = registration,
      s' = { ...s, failures: s.failures + 1 },
    },
    lastAction' = label,
    keepPrior,
  }

  action request(requested: Registration, label: Action): bool =
    requestJudged(sameMessage(registration, requested), requested, label)

  action watch: bool = request(WatchingPlain, Watch)
  action watchWithFirst: bool = request(WatchingFirst, WatchWithFirst)
  action watchWithSecond: bool = request(WatchingSecond, WatchWithSecond)
  action watchWithSecondByTypeOnly: bool =
    requestJudged(sameMessageByTypeOnly(registration, WatchingSecond), WatchingSecond, WatchWithSecond)

  action unwatch: bool = all {
    s.targetAlive,
    registration' = NotWatching,
    s' = { ...s, watching: false },
    lastAction' = Unwatch,
    keepPrior,
  }

  pure def noticeOf(r: Registration): Received =
    if (r == WatchingPlain) GotTerminated
    else if (r == WatchingFirst) GotFirst
    else if (r == WatchingSecond) GotSecond
    else NothingYet

  action stopTarget: bool = all {
    s.targetAlive,
    registration' = NotWatching,
    s' = { ...s, targetAlive: false, watching: false, received: noticeOf(registration) },
    lastAction' = StopTarget,
    keepPrior,
  }

  action step: bool = any { watch, watchWithFirst, watchWithSecond, unwatch, stopTarget }

  pure def requestedBy(a: Action): Registration =
    if (a == Watch) WatchingPlain
    else if (a == WatchWithFirst) WatchingFirst
    else if (a == WatchWithSecond) WatchingSecond
    else NotWatching

  /// watch / watchWith (DeathWatch.scala:38-62) and checkWatchingSame
  /// (126-131): the first request registers its message; a later one keeps
  /// the registration, and fails exactly when its message differs.
  val requestKeepsOrFails: bool =
    val requested = requestedBy(lastAction)
    requested != NotWatching implies (
      if (prior.registration == NotWatching)
        registration == requested and s.failures == prior.failures
      else all {
        registration == prior.registration,
        s.failures == prior.failures + (if (prior.registration != requested) 1 else 0),
      }
    )

  /// watchedActorTerminated and receivedTerminated (DeathWatch.scala:82-112):
  /// the watcher receives the notice of the registration it had.
  val stopDeliversTheRegisteredNotice: bool =
    lastAction == StopTarget implies s.received == noticeOf(prior.registration)

  val invariant: bool = all {
    s.watching == (registration != NotWatching),
    s.targetAlive implies s.received == NothingYet,
    s.failures >= 0,
    requestKeepsOrFails,
    stopDeliversTheRegisteredNotice,
  }

  run watchTwiceIsIdempotentTest = init
    .then(watch)
    .then(watch).expect(s.failures == 0 and s.watching)
    .then(stopTarget).expect(s.received == GotTerminated and invariant)

  run watchWithAnEqualMessageIsIdempotentTest = init
    .then(watchWithFirst)
    .then(watchWithFirst).expect(s.failures == 0 and s.watching)
    .then(stopTarget).expect(s.received == GotFirst and invariant)

  run watchWithAnotherValueFailsTest = init
    .then(watchWithFirst)
    .then(watchWithSecond).expect(s.failures == 1 and s.watching)
    .then(stopTarget).expect(s.received == GotFirst and invariant)

  run watchAfterWatchWithFailsTest = init
    .then(watchWithFirst)
    .then(watch).expect(s.failures == 1)
    .then(stopTarget).expect(s.received == GotFirst and invariant)

  run watchWithAfterWatchFailsTest = init
    .then(watch)
    .then(watchWithFirst).expect(s.failures == 1)
    .then(stopTarget).expect(s.received == GotTerminated and invariant)

  run redefinitionAfterUnwatchTest = init
    .then(watchWithFirst)
    .then(unwatch).expect(not(s.watching))
    .then(watchWithSecond).expect(s.failures == 0 and s.watching)
    .then(stopTarget).expect(s.received == GotSecond and invariant)

  // Negative control (#1798): the #1468 comparison accepts Second over
  // First without a failure, which the invariant rejects.
  run bugAcceptsAnotherValueTest = init
    .then(watchWithFirst)
    .then(watchWithSecondByTypeOnly).expect(s.failures == 0 and not(invariant))
}
