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

// Tail-chopping router candidate scheduling, backup-request interval, and
// single-winner completion (#1254).
//
// Pekko v2.0.0:
// - TailChoppingRoutees sends to the first shuffled routee immediately, then
//   sends to subsequent routees every `interval` until a reply arrives, all
//   routees are exhausted, or `within` expires (TailChopping.scala:544-575).
// - First completion (reply or AskTimeoutException) wins; pending interval and
//   within timers are cancelled and later replies are ignored.
module tail_chopping_router {
  type Mode = Fixed | DuplicateDelivery | SendsAfterComplete

  pure def shouldArmNextInterval(routeeCount: int, nextIndex: int, completed: bool): bool =
    not(completed) and nextIndex < routeeCount

  type Request = {
    routeeCount: int,
    nextIndex: int,
    askedCount: int,
    askedAtComplete: int,
    completed: bool,
    deliveries: int,
    outcome: str,
    intervalArmed: bool,
    withinArmed: bool,
    mode: Mode,
  }

  var req: Request
  var lastAction: str

  action initWith(routeeCount: int, mode: Mode): bool = all {
    req' = {
      routeeCount: routeeCount,
      nextIndex: 0,
      askedCount: 0,
      askedAtComplete: -1,
      completed: false,
      deliveries: 0,
      outcome: "pending",
      intervalArmed: false,
      withinArmed: false,
      mode: mode,
    },
    lastAction' = "init",
  }

  action init = initWith(3, Fixed)

  action startRequest = all {
    req.askedCount == 0,
    not(req.completed),
    req.routeeCount > 0,
    val nextIdx = 1
    req' = {
      ...req,
      nextIndex: nextIdx,
      askedCount: 1,
      withinArmed: true,
      intervalArmed: shouldArmNextInterval(req.routeeCount, nextIdx, false),
    },
    lastAction' = "startRequest",
  }

  action intervalTick = all {
    req.intervalArmed or req.mode == SendsAfterComplete,
    if (req.completed) {
      if (req.mode == SendsAfterComplete and req.nextIndex < req.routeeCount) {
        req' = { ...req, nextIndex: req.nextIndex + 1, askedCount: req.askedCount + 1 }
      } else {
        req' = { ...req, intervalArmed: false }
      }
    } else if (req.nextIndex < req.routeeCount) {
      val nextIdx = req.nextIndex + 1
      req' = {
        ...req,
        nextIndex: nextIdx,
        askedCount: req.askedCount + 1,
        intervalArmed: shouldArmNextInterval(req.routeeCount, nextIdx, false),
      }
    } else {
      req' = { ...req, intervalArmed: false }
    },
    lastAction' = "intervalTick",
  }

  action routeeReplies = all {
    req.askedCount > 0,
    if (not(req.completed)) {
      req' = {
        ...req,
        askedAtComplete: req.askedCount,
        completed: true,
        deliveries: req.deliveries + 1,
        outcome: "reply",
        intervalArmed: false,
        withinArmed: false,
      }
    } else if (req.mode == DuplicateDelivery) {
      req' = { ...req, deliveries: req.deliveries + 1 }
    } else {
      req' = req
    },
    lastAction' = "routeeReplies",
  }

  action withinExpires = all {
    req.withinArmed,
    if (not(req.completed)) {
      req' = {
        ...req,
        askedAtComplete: req.askedCount,
        completed: true,
        deliveries: req.deliveries + 1,
        outcome: "timeout",
        intervalArmed: false,
        withinArmed: false,
      }
    } else {
      req' = { ...req, withinArmed: false }
    },
    lastAction' = "withinExpires",
  }

  action step = any {
    startRequest,
    intervalTick,
    routeeReplies,
    withinExpires,
  }

  val atMostOneDelivery = req.deliveries <= 1

  val nextIndexBounded = 0 <= req.nextIndex and req.nextIndex <= req.routeeCount

  val completedDisarmsTimers =
    req.completed implies (not(req.intervalArmed) and not(req.withinArmed))

  val askedMatchesNextIndex = req.askedCount == req.nextIndex

  val deliveryMatchesCompleted = (req.deliveries == 1) == req.completed

  val noSendsAfterComplete = req.completed implies req.askedCount == req.askedAtComplete

  val invariant = all {
    atMostOneDelivery,
    nextIndexBounded,
    completedDisarmsTimers,
    askedMatchesNextIndex,
    deliveryMatchesCompleted,
    noSendsAfterComplete,
  }

  run fastFirstReplyCancelsTimersTest =
    initWith(3, Fixed)
      .then(startRequest)
      .then(routeeReplies)
      .expect(req.completed and req.deliveries == 1 and req.askedCount == 1 and not(req.intervalArmed) and not(req.withinArmed))

  run backupRequestOnIntervalTest =
    initWith(2, Fixed)
      .then(startRequest)
      .then(intervalTick)
      .then(routeeReplies)
      .expect(req.completed and req.askedCount == 2 and req.deliveries == 1 and req.outcome == "reply")

  run withinTimeoutAfterExhaustionTest =
    initWith(2, Fixed)
      .then(startRequest)
      .then(intervalTick)
      .then(withinExpires)
      .expect(req.completed and req.askedCount == 2 and req.deliveries == 1 and req.outcome == "timeout")

  run lateReplyIgnoredTest =
    initWith(2, Fixed)
      .then(startRequest)
      .then(intervalTick)
      .then(routeeReplies)
      .then(routeeReplies)
      .expect(req.deliveries == 1)

  run bugDuplicateDeliveryTest =
    initWith(2, DuplicateDelivery)
      .then(startRequest)
      .then(routeeReplies)
      .then(routeeReplies)
      .expect(not(atMostOneDelivery))

  run bugSendsAfterCompleteTest =
    initWith(3, SendsAfterComplete)
      .then(startRequest)
      .then(routeeReplies)
      .then(intervalTick)
      .expect(req.askedCount == 2 and not(noSendsAfterComplete))
}
