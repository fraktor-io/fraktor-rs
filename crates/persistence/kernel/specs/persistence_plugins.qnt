// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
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

// How callers that ask for one plugin at the same time share it (#2587). Internal model.
//
// Pekko v2.0.0 source:
//   persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala
//     168-172    the actor of a plugin is a `lazy val`, which one caller makes
//     298-313    a lookup of the event adapters does not start the actor
//     362-368    a lookup of the journal does
//     387-400    one holder for each path, whoever asks first
//     437-451    the holder creates the event adapters at once
//   actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala
//     1208-1252  the first caller creates the holder, the others wait, and its failure is kept
//
// Deliberate changes to Pekko's sequence:
//   - A caller that waits for the holder gives up after the `creation-timeout` of the system. The
//     replays end before that, so it is not modelled.
//   - All callers ask for the same path, so the table of the holders is not modelled.
module persistence_plugins {
  // The last action with its arguments, so that a replay can repeat it.
  type Action =
    | Init
    | Ask({ caller: str, wants: str })
    | Finish({ caller: str, succeeds: bool })

  pure val CALLERS = Set("a", "b", "c")
  pure val WANTS = Set("adapters", "actor")

  // What a caller does. One that is `making` something is in the code of the plugin.
  pure val IDLE = "idle"
  pure val MAKING_ADAPTERS = "making the adapters"
  pure val AWAITING_ADAPTERS = "awaiting the adapters"
  pure val MAKING_ACTOR = "making the actor"
  pure val AWAITING_ACTOR = "awaiting the actor"
  pure val HAS_ADAPTERS = "has the adapters"
  pure val HAS_ACTOR = "has the actor"
  pure val FAILED = "failed"

  // The event adapters of the plugin: not made yet, made, or failed for good.
  type Adapters = Unmade | Made | Broken

  type Plugin = { adapters: Adapters, started: int, callers: str -> str, wants: str -> str }

  var lastAction: Action
  var plugin: Plugin
  // What a replay compares: what each caller does, and how many actors were started.
  var a: str
  var b: str
  var c: str
  var started: int

  pure def callersIn(plugin: Plugin, phase: str): Set[str] =
    CALLERS.filter(caller => plugin.callers.get(caller) == phase)

  pure def setPhase(plugin: Plugin, caller: str, phase: str): Plugin =
    { ...plugin, callers: plugin.callers.set(caller, phase) }

  // --- what a caller does next ---

  pure def askForActor(plugin: Plugin, caller: str): str =
    if (plugin.wants.get(caller) == "adapters") HAS_ADAPTERS
    else if (plugin.started > 0) HAS_ACTOR
    else if (callersIn(plugin, MAKING_ACTOR) != Set()) AWAITING_ACTOR
    else MAKING_ACTOR

  pure def askForAdapters(plugin: Plugin, caller: str): str =
    match plugin.adapters {
      | Made => askForActor(plugin, caller)
      | Broken => FAILED
      | Unmade => if (callersIn(plugin, MAKING_ADAPTERS) != Set()) AWAITING_ADAPTERS else MAKING_ADAPTERS
    }

  // The callers that `goOn` ask again, `first` before the others. The order of those makes no
  // difference: after `first` somebody makes the actor, or nobody has to.
  pure def goOn(plugin: Plugin, goingOn: Set[str], first: str): Plugin = {
    val firstWent = setPhase(plugin, first, askForAdapters(plugin, first))
    { ...firstWent, callers: CALLERS.mapBy(caller =>
      if (goingOn.contains(caller) and caller != first) askForAdapters(firstWent, caller)
      else firstWent.callers.get(caller)) }
  }

  // --- actions ---

  action become(after: Plugin): bool = all {
    plugin' = after,
    a' = after.callers.get("a"),
    b' = after.callers.get("b"),
    c' = after.callers.get("c"),
    started' = after.started,
  }

  action init = all {
    lastAction' = Init,
    become({
      adapters: Unmade,
      started: 0,
      callers: CALLERS.mapBy(_ => IDLE),
      wants: CALLERS.mapBy(_ => "adapters"),
    }),
  }

  action ask(caller: str, wants: str): bool = all {
    plugin.callers.get(caller) == IDLE,
    lastAction' = Ask({ caller: caller, wants: wants }),
    val asking = { ...plugin, wants: plugin.wants.set(caller, wants) }
    become(setPhase(asking, caller, askForAdapters(asking, caller))),
  }

  // The code of the plugin returns. The caller and those that waited for it go on until each is in
  // such code again, waits, or is done.
  action finishAdapters(caller: str, succeeds: bool, first: str): bool = {
    val goingOn = callersIn(plugin, AWAITING_ADAPTERS).union(Set(caller))
    val racing = goingOn.filter(other => plugin.wants.get(other) == "actor")
    all {
      plugin.callers.get(caller) == MAKING_ADAPTERS,
      if (racing == Set()) first == caller else racing.contains(first),
      become(goOn({ ...plugin, adapters: if (succeeds) Made else Broken }, goingOn, first)),
    }
  }

  // A caller whose actor fails does not try again. One that waited does.
  action finishActor(caller: str, succeeds: bool, first: str): bool = {
    val waiting = callersIn(plugin, AWAITING_ACTOR)
    val finished = setPhase(plugin, caller, if (succeeds) HAS_ACTOR else FAILED)
    val counted = { ...finished, started: if (succeeds) plugin.started + 1 else plugin.started }
    all {
      plugin.callers.get(caller) == MAKING_ACTOR,
      or { waiting == Set(), waiting.contains(first) },
      become(if (waiting == Set()) counted else goOn(counted, waiting, first)),
    }
  }

  action finish(caller: str, succeeds: bool, first: str): bool = all {
    lastAction' = Finish({ caller: caller, succeeds: succeeds }),
    any {
      finishAdapters(caller, succeeds, first),
      finishActor(caller, succeeds, first),
    },
  }

  action step = {
    nondet caller = oneOf(CALLERS)
    any {
      {
        nondet wants = oneOf(WANTS)
        ask(caller, wants)
      },
      {
        nondet succeeds = oneOf(Set(true, false))
        nondet first = oneOf(CALLERS)
        finish(caller, succeeds, first)
      },
    }
  }

  // --- invariants ---

  val oneMakesIt = and {
    callersIn(plugin, MAKING_ADAPTERS).size() <= 1,
    callersIn(plugin, MAKING_ACTOR).size() <= 1,
  }

  val oneActorIsStarted = started <= 1

  val adaptersStartNoActor =
    CALLERS.forall(caller => plugin.wants.get(caller) == "adapters") implies
      started == 0 and callersIn(plugin, MAKING_ACTOR) == Set()

  val nobodyWaitsForNothing = and {
    callersIn(plugin, AWAITING_ADAPTERS) != Set() implies callersIn(plugin, MAKING_ADAPTERS) != Set(),
    callersIn(plugin, AWAITING_ACTOR) != Set() implies callersIn(plugin, MAKING_ACTOR) != Set(),
  }

  val brokenAdaptersStayBroken = plugin.adapters == Broken implies and {
    started == 0,
    CALLERS.forall(caller => Set(IDLE, FAILED).contains(plugin.callers.get(caller))),
  }

  val invariant = and {
    oneMakesIt,
    oneActorIsStarted,
    adaptersStartNoActor,
    nobodyWaitsForNothing,
    brokenAdaptersStayBroken,
  }

  // --- runs. Who goes on first is a race, so no run has two callers that could start the actor then ---

  run callersShareOneActorTest = init
    .then(ask("a", "adapters"))
    .then(ask("b", "actor"))
    .expect(invariant and a == MAKING_ADAPTERS and b == AWAITING_ADAPTERS)
    .then(finish("a", true, "b"))
    .expect(invariant and a == HAS_ADAPTERS and b == MAKING_ACTOR)
    .then(ask("c", "actor"))
    .expect(invariant and c == AWAITING_ACTOR)
    .then(finish("b", true, "c"))
    .expect(invariant and b == HAS_ACTOR and c == HAS_ACTOR and started == 1)

  run lookupStartsNoActorTest = init
    .then(ask("a", "adapters"))
    .then(finish("a", true, "a"))
    .expect(invariant and a == HAS_ADAPTERS and started == 0)

  run adaptersStartNoActorTest = init
    .then(ask("a", "adapters"))
    .then(finish("a", true, "a"))
    .expect(invariant and a == HAS_ADAPTERS and started == 0)
    .then(ask("b", "actor"))
    .then(ask("c", "adapters"))
    .expect(invariant and b == MAKING_ACTOR and c == HAS_ADAPTERS)
    .then(finish("b", true, "b"))
    .expect(invariant and b == HAS_ACTOR and started == 1)

  // The caller that waited tries again.
  run failedActorIsTriedAgainTest = init
    .then(ask("a", "actor"))
    .then(finish("a", true, "a"))
    .then(ask("b", "actor"))
    .then(finish("a", false, "b"))
    .expect(invariant and a == FAILED and b == MAKING_ACTOR and started == 0)
    .then(finish("b", true, "b"))
    .then(ask("c", "actor"))
    .expect(invariant and b == HAS_ACTOR and c == HAS_ACTOR and started == 1)

  run failedAdaptersAreKeptTest = init
    .then(ask("a", "adapters"))
    .then(ask("b", "actor"))
    .then(finish("a", false, "b"))
    .expect(invariant and a == FAILED and b == FAILED)
    .then(ask("c", "actor"))
    .expect(invariant and c == FAILED and started == 0)
}
