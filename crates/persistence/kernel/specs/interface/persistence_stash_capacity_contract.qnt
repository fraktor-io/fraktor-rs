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

// Capacity and overflow behavior of the stash that keeps the commands of a recovering actor
// (#2433, #2515, #2516).
//
// Pekko v2.0.0 source:
//   actor/src/main/resources/reference.conf:696-700            classic stash-capacity = -1 (unbounded)
//   actor/src/main/scala/org/apache/pekko/actor/Stash.scala:148-186  <= 0 means unbounded
//   persistence/src/main/resources/reference.conf:20-23        classic internal-stash-overflow-strategy = throw
//   persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:118,222-235
//   persistence-typed/src/main/resources/reference.conf:29,31-39     typed default 4096, drop on overflow
//   persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedSettings.scala:64-65
//   persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:54-72
module persistence_stash_capacity {
  // The last action with its arguments, so that a replay can repeat it.
  type Action =
    | Init
    | UseDefault
    | UseClassicDefault
    | Choose({ capacity: int })
    | ChooseClassic({ capacity: int })
    | Arrive({ commands: int })

  pure val DEFAULT_CAPACITY = 4096

  var lastAction: Action
  var usesDefault: bool
  var usesClassicDefault: bool
  // What a replay compares. `capacity` is 0 when unconfigured or unbounded.
  var configured: bool
  var unbounded: bool
  var failOnOverflow: bool
  var stopped: bool
  var capacity: int
  var stashed: int
  var overflowed: int

  action init = all {
    lastAction' = Init,
    usesDefault' = false,
    usesClassicDefault' = false,
    configured' = false,
    unbounded' = false,
    failOnOverflow' = false,
    stopped' = false,
    capacity' = 0,
    stashed' = 0,
    overflowed' = 0,
  }

  action configureTyped(chosen: int): bool = all {
    not(configured),
    configured' = (chosen > 0),
    unbounded' = false,
    failOnOverflow' = false,
    stopped' = false,
    capacity' = chosen,
    stashed' = stashed,
    overflowed' = overflowed,
  }

  action useDefault = all {
    lastAction' = UseDefault,
    usesDefault' = true,
    usesClassicDefault' = false,
    configureTyped(DEFAULT_CAPACITY),
  }

  action useClassicDefault = all {
    not(configured),
    lastAction' = UseClassicDefault,
    usesDefault' = false,
    usesClassicDefault' = true,
    configured' = true,
    unbounded' = true,
    failOnOverflow' = true,
    stopped' = false,
    capacity' = 0,
    stashed' = stashed,
    overflowed' = overflowed,
  }

  action choose(chosen: int): bool = all {
    lastAction' = Choose({ capacity: chosen }),
    usesDefault' = false,
    usesClassicDefault' = false,
    configureTyped(chosen),
  }

  action chooseClassic(chosen: int): bool = all {
    not(configured),
    lastAction' = ChooseClassic({ capacity: chosen }),
    usesDefault' = false,
    usesClassicDefault' = false,
    configured' = true,
    unbounded' = (chosen <= 0),
    failOnOverflow' = true,
    stopped' = false,
    capacity' = if (chosen <= 0) 0 else chosen,
    stashed' = stashed,
    overflowed' = overflowed,
  }

  action arrive(commands: int): bool = {
    val room = if (unbounded) commands else (capacity - stashed)
    val kept = if (commands < room) commands else room
    val spilled = commands - kept
    all {
      configured,
      not(stopped),
      lastAction' = Arrive({ commands: commands }),
      usesDefault' = usesDefault,
      usesClassicDefault' = usesClassicDefault,
      configured' = configured,
      unbounded' = unbounded,
      failOnOverflow' = failOnOverflow,
      stopped' = if (spilled > 0 and failOnOverflow) true else stopped,
      capacity' = capacity,
      stashed' = stashed + kept,
      overflowed' = overflowed + (if (spilled > 0 and failOnOverflow) 1 else spilled),
    }
  }

  action step = any {
    useDefault,
    useClassicDefault,
    {
      nondet chosen = oneOf(Set(0, 1, 2))
      choose(chosen)
    },
    {
      nondet chosen = oneOf(Set(-1, 0, 1))
      chooseClassic(chosen)
    },
    {
      nondet commands = oneOf(Set(1, 1024, 4096))
      all { overflowed == 0, not(stopped), arrive(commands) }
    },
  }

  // --- invariants ---

  val defaultIsThatOfPekko = usesDefault implies (not(unbounded) and capacity == 4096)
  val classicDefaultIsUnbounded = usesClassicDefault implies (unbounded and failOnOverflow)
  val zeroIsRefused = (configured and not(unbounded)) implies capacity > 0
  val stashIsBounded = (not(unbounded)) implies stashed <= capacity
  val unboundedNeverOverflows = unbounded implies overflowed == 0
  val onlyFullStashOverflows = overflowed > 0 implies (not(unbounded) and stashed == capacity)
  val classicOverflowStopsActor = (overflowed > 0 and failOnOverflow) implies stopped

  val invariant = and {
    defaultIsThatOfPekko,
    classicDefaultIsUnbounded,
    zeroIsRefused,
    stashIsBounded,
    unboundedNeverOverflows,
    onlyFullStashOverflows,
    classicOverflowStopsActor,
  }

  // --- runs ---

  run defaultCapacityTest = init
    .then(useDefault)
    .then(arrive(4096))
    .expect(invariant and stashed == 4096 and overflowed == 0 and not(stopped))
    .then(arrive(1))
    .expect(invariant and stashed == 4096 and overflowed == 1 and not(stopped))

  run zeroIsRefusedTest = init
    .then(choose(0))
    .expect(invariant and not(configured))
    .then(choose(1))
    .then(arrive(1))
    .expect(invariant and stashed == 1 and overflowed == 0)
    .then(arrive(1))
    .expect(invariant and stashed == 1 and overflowed == 1)

  run classicDefaultUnboundedTest = init
    .then(useClassicDefault)
    .then(arrive(4097))
    .expect(invariant and unbounded and stashed == 4097 and overflowed == 0 and not(stopped))

  run classicBoundedOverflowFailsTest = init
    .then(chooseClassic(1))
    .then(arrive(1))
    .expect(invariant and stashed == 1 and overflowed == 0 and not(stopped))
    .then(arrive(1))
    .expect(invariant and stashed == 1 and overflowed == 1 and stopped)
}
