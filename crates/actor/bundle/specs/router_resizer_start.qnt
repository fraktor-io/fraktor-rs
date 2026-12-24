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

// Synchronous pool router creation when a held message triggers a resizer
// failure (#2650).
//
// Apache Pekko v2.0.0:
// - `RepointableActorRef.point` starts the cell and then drains held messages
//   in `UnstartedCell.replaceWith` (`actor/RepointableActorRef.scala:129-131, 224-250`).
// - A resizer exception during held-message routing unwinds into
//   `LocalActorRefProvider.actorOf`'s `try` (`actor/ActorRefProvider.scala:745-762`),
//   wrapping it in `ConfigurationException`.
// - `Children.makeChild` unreserves the child name in its `catch` block before
//   re-throwing to the caller (`actor/dungeon/Children.scala:335-337`), so an
//   immediate creation under the same name succeeds.
module router_resizer_start {
  var nameTaken: bool
  var lastSpawnResult: str
  var lastReuseResult: str
  var bug: str

  action initWith(modeBug: str): bool = all {
    nameTaken' = false,
    lastSpawnResult' = "none",
    lastReuseResult' = "none",
    bug' = modeBug,
  }

  action init = initWith("none")
  action initBugNameStaysTaken = initWith("name-stays-taken")
  action initBugReuseReportsNameTaken = initWith("reuse-reports-name-taken")

  // Create a named pool router whose resizer throws when routing a message
  // held during initial start: returns ConfigurationException and frees the
  // name immediately before returning to the caller.
  action spawnThrowingHeldMessage: bool = all {
    not(nameTaken),
    nameTaken' = bug == "name-stays-taken",
    lastSpawnResult' = "configuration-exception",
    lastReuseResult' = lastReuseResult,
    bug' = bug,
  }

  // Create a named pool router whose resizer succeeds on a held message:
  // returns Ok and keeps the name taken.
  action spawnHealthyHeldMessage: bool = all {
    not(nameTaken),
    nameTaken' = true,
    lastSpawnResult' = "ok",
    lastReuseResult' = lastReuseResult,
    bug' = bug,
  }

  // Immediately create another actor under the same name in the same parent
  // turn (without waiting for any asynchronous stop).
  action reuseSameName: bool = all {
    lastSpawnResult != "none",
    lastReuseResult == "none",
    nameTaken' = true,
    lastSpawnResult' = lastSpawnResult,
    lastReuseResult' = if (nameTaken or bug == "reuse-reports-name-taken") "name-taken" else "ok",
    bug' = bug,
  }

  // Terminal no-op once the name-reuse check has completed.
  action done: bool = all {
    lastReuseResult != "none",
    nameTaken' = nameTaken,
    lastSpawnResult' = lastSpawnResult,
    lastReuseResult' = lastReuseResult,
    bug' = bug,
  }

  action step = any {
    spawnThrowingHeldMessage,
    spawnHealthyHeldMessage,
    reuseSameName,
    done,
  }

  val failedStartFreesName =
    (lastSpawnResult == "configuration-exception" and lastReuseResult == "none") implies not(nameTaken)

  val reuseAfterFailureSucceeds =
    (lastSpawnResult == "configuration-exception" and lastReuseResult != "none") implies (lastReuseResult == "ok")

  val reuseAfterSuccessConflicts =
    (lastSpawnResult == "ok" and lastReuseResult != "none") implies (lastReuseResult == "name-taken")

  val invariant = all {
    failedStartFreesName,
    reuseAfterFailureSucceeds,
    reuseAfterSuccessConflicts,
  }

  run throwingHeldMessageFreesNameTest = init
    .then(spawnThrowingHeldMessage)
    .expect(invariant and not(nameTaken) and lastSpawnResult == "configuration-exception")
    .then(reuseSameName)
    .expect(invariant and nameTaken and lastReuseResult == "ok")

  run healthyHeldMessageKeepsNameTest = init
    .then(spawnHealthyHeldMessage)
    .expect(invariant and nameTaken and lastSpawnResult == "ok")
    .then(reuseSameName)
    .expect(invariant and nameTaken and lastReuseResult == "name-taken")
}
