// SPDX-License-Identifier: Apache-2.0
// spec-kind: behavioral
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

// Capacity of the stash that keeps the commands of a recovering actor (#2433, #2515).
//
// Pekko v2.0.0 source, persistence-typed/src/main:
//   resources/reference.conf
//     29         the default of `stash-capacity`
//     31-39      a command that does not fit is dropped by default, or fails the actor
//   scala/org/apache/pekko/persistence/typed/internal/EventSourcedSettings.scala
//     64-65      a capacity of zero or less is refused
//   scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala
//     54-72      a warning and `Dropped`, or the failure
//
// Deliberate changes to Pekko's sequence:
//   - Temporary, #2560: a refused capacity leaves the actor unconfigured, so that another one can be
//     chosen. In Pekko, the actor fails to start. Only zero is tried here, because the type of the
//     capacity has no negative numbers and nothing reads one from a text yet.
//   - Temporary, #2561: the actor returns a command that does not fit, and its host decides what
//     happens to it.
//   - Commands that arrive one after another are one step.
module persistence_stash_capacity {
  // The last action with its arguments, so that a replay can repeat it.
  type Action =
    | Init
    | UseDefault
    | Choose({ capacity: int })
    | Arrive({ commands: int })

  pure val DEFAULT_CAPACITY = 4096

  var lastAction: Action
  var usesDefault: bool
  // What a replay compares. `capacity` is 0 until the actor is configured.
  var configured: bool
  var capacity: int
  var stashed: int
  var overflowed: int

  action init = all {
    lastAction' = Init,
    usesDefault' = false,
    configured' = false,
    capacity' = 0,
    stashed' = 0,
    overflowed' = 0,
  }

  action configure(chosen: int): bool = all {
    not(configured),
    configured' = (chosen > 0),
    capacity' = chosen,
    stashed' = stashed,
    overflowed' = overflowed,
  }

  action useDefault = all {
    lastAction' = UseDefault,
    usesDefault' = true,
    configure(DEFAULT_CAPACITY),
  }

  action choose(chosen: int): bool = all {
    lastAction' = Choose({ capacity: chosen }),
    usesDefault' = false,
    configure(chosen),
  }

  action arrive(commands: int): bool = {
    val room = capacity - stashed
    val kept = if (commands < room) commands else room
    all {
      configured,
      lastAction' = Arrive({ commands: commands }),
      usesDefault' = usesDefault,
      configured' = configured,
      capacity' = capacity,
      stashed' = stashed + kept,
      overflowed' = overflowed + commands - kept,
    }
  }

  action step = any {
    useDefault,
    {
      nondet chosen = oneOf(Set(0, 1, 2))
      choose(chosen)
    },
    {
      nondet commands = oneOf(Set(1, 1024, 4096))
      all { overflowed == 0, arrive(commands) }
    },
  }

  // --- invariants ---

  val defaultIsThatOfPekko = usesDefault implies capacity == 4096
  val zeroIsRefused = configured implies capacity > 0
  val stashIsBounded = stashed <= capacity
  val onlyFullStashOverflows = overflowed > 0 implies stashed == capacity

  val invariant = and {
    defaultIsThatOfPekko,
    zeroIsRefused,
    stashIsBounded,
    onlyFullStashOverflows,
  }

  // --- runs ---

  run defaultCapacityTest = init
    .then(useDefault)
    .then(arrive(4096))
    .expect(invariant and stashed == 4096 and overflowed == 0)
    .then(arrive(1))
    .expect(invariant and stashed == 4096 and overflowed == 1)

  run zeroIsRefusedTest = init
    .then(choose(0))
    .expect(invariant and not(configured))
    .then(choose(1))
    .then(arrive(1))
    .expect(invariant and stashed == 1 and overflowed == 0)
    .then(arrive(1))
    .expect(invariant and stashed == 1 and overflowed == 1)
}
