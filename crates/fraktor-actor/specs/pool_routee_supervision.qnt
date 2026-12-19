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

// Who decides the failure of a routee of a pool router (#1355, #1879).
//
// Pekko v2.0.0:
// - RouterPoolActor takes Pool.supervisorStrategy as its supervisorStrategy
//   (routing/RoutedActorCell.scala:195). When unset, Pool.defaultSupervisorStrategy
//   is OneForOneStrategy() { case _ => Escalate } (routing/RouterConfig.scala:180-182).
//   A routee the pool adds later with AdjustPoolSize is a child of the same head
//   and is supervised by the same strategy.
// - Under DefaultEscalate, the head escalates so it fails with the routee's cause
//   and its parent decides (dungeon/FaultHandling.scala:305-317). A parent that
//   restarts the head restarts every child it keeps (finishRecreate), since the
//   head does not stop its children in preRestart (RoutedActorCell.scala:187-189).
// - Under a custom OneForOneStrategy returning Restart (CustomRestart), the head
//   restarts only the failed routee and does not escalate to its parent.
// - Under a custom OneForOneStrategy returning Stop (CustomStop), the head stops
//   the failed routee, receives Terminated from its watch, removes the routee from
//   the pool, and stops itself once the last routee is removed
//   (RouterActor.scala / RoutedActorCell.scala).
// - RoutingSpec.scala:147-183 supplies a strategy that sends the first routee's
//   ActorKilledException to the test actor and escalates to the head's parent.
//   GetRoutees returns one routee with direct configuration and three for /router1.
//
// In the growth runs, the pool starts with three routees and grow adds one
// through AdjustPoolSize (bounded to two growths). The parent restarts the head.
// A failure is decided before the next input.
//
// The modes other than Fixed are negative controls:
//   RestartInPool              : #1355: under DefaultEscalate, the head restarts
//                                the failed routee alone; the parent hears nothing.
//   GrownRestartsAlone         : #1355: under DefaultEscalate, initial routees
//                                escalate, but a routee grow adds restarts alone.
//   CustomRestartEscalates     : #1879: under CustomRestart, the head escalates
//                                instead of restarting the failed routee alone.
//   CustomStopKeepsRoutee      : #1879: under CustomStop, the head stops the
//                                routee without removing it on Terminated.
//   CustomStopKeepsRouterAlive : #1879: under CustomStop, the head removes the
//                                last routee without stopping the router itself.
module pool_routee_supervision {
  type Strategy = DefaultEscalate | CustomRestart | CustomStop | SuppliedDirect | SuppliedFromConfig

  type Mode =
    | Fixed
    | RestartInPool
    | GrownRestartsAlone
    | CustomRestartEscalates
    | CustomStopKeepsRoutee
    | CustomStopKeepsRouterAlive
    | SuppliedReplacedWithDefault
    | SuppliedDoesNotEscalate

  pure val initialRoutees = 3

  type Pool = {
    // The routees the head keeps.
    routees: int,
    // How many routees were added through AdjustPoolSize.
    grown: int,
    // The failures of a routee so far, and those the parent's strategy decided.
    failed: int,
    escalated: int,
    // ActorKilledException reports from the supplied strategy to the test actor.
    strategyCalls: int,
    // How many routees ran postRestart during the last input.
    restarted: int,
    // Whether the router head stopped itself after removing the last routee.
    routerStopped: bool,
    strategy: Strategy,
    mode: Mode,
  }

  var pool: Pool

  pure def suppliedEscalator(strategy: Strategy): bool =
    strategy == SuppliedDirect or strategy == SuppliedFromConfig

  pure def started(strategy: Strategy, mode: Mode): Pool = {
    routees: if (strategy == SuppliedDirect) 1 else initialRoutees,
    grown: 0,
    failed: 0,
    escalated: 0,
    strategyCalls: 0,
    restarted: 0,
    routerStopped: false,
    strategy: strategy,
    mode: mode,
  }

  action initWith(strategy: Strategy, mode: Mode): bool =
    pool' = started(strategy, mode)

  action init = {
    nondet strategy = Set(DefaultEscalate, CustomRestart, CustomStop, SuppliedDirect, SuppliedFromConfig).oneOf()
    pool' = started(strategy, Fixed)
  }

  action initDefaultEscalate = initWith(DefaultEscalate, Fixed)
  action initCustomRestart = initWith(CustomRestart, Fixed)
  action initCustomStop = initWith(CustomStop, Fixed)
  action initRestartInPool = initWith(DefaultEscalate, RestartInPool)
  action initGrownRestartsAlone = initWith(DefaultEscalate, GrownRestartsAlone)
  action initCustomRestartEscalates = initWith(CustomRestart, CustomRestartEscalates)
  action initCustomStopKeepsRoutee = initWith(CustomStop, CustomStopKeepsRoutee)
  action initCustomStopKeepsRouterAlive = initWith(CustomStop, CustomStopKeepsRouterAlive)
  action initSuppliedDirect = initWith(SuppliedDirect, Fixed)
  action initSuppliedFromConfig = initWith(SuppliedFromConfig, Fixed)
  action initSuppliedDirectDefault = initWith(SuppliedDirect, SuppliedReplacedWithDefault)
  action initSuppliedFromConfigDefault = initWith(SuppliedFromConfig, SuppliedReplacedWithDefault)
  action initSuppliedDirectSwallowed = initWith(SuppliedDirect, SuppliedDoesNotEscalate)
  action initSuppliedFromConfigSwallowed = initWith(SuppliedFromConfig, SuppliedDoesNotEscalate)

  action grow = all {
    not(suppliedEscalator(pool.strategy)),
    not(pool.routerStopped),
    pool.grown < 2,
    pool' = { ...pool, routees: pool.routees + 1, grown: pool.grown + 1, restarted: 0 },
  }

  // The routee at `index` fails in its receive.
  pure def routeeFails(state: Pool, index: int): Pool =
    match state.strategy {
      | DefaultEscalate => {
          val escalates = state.mode == Fixed or (state.mode == GrownRestartsAlone and index < initialRoutees)
          {
            ...state,
            failed: state.failed + 1,
            escalated: if (escalates) state.escalated + 1 else state.escalated,
            restarted: if (escalates) state.routees else 1,
          }
        }
      | CustomRestart => {
          val escalates = state.mode == CustomRestartEscalates
          {
            ...state,
            failed: state.failed + 1,
            escalated: if (escalates) state.escalated + 1 else state.escalated,
            restarted: if (escalates) state.routees else 1,
          }
        }
      | CustomStop => {
          val removes = state.mode != CustomStopKeepsRoutee
          val nextRoutees = if (removes) state.routees - 1 else state.routees
          val stopsRouter = state.mode != CustomStopKeepsRouterAlive and nextRoutees == 0
          {
            ...state,
            routees: nextRoutees,
            failed: state.failed + 1,
            restarted: 0,
            routerStopped: state.routerStopped or stopsRouter,
          }
        }
      | SuppliedDirect => killed(state)
      | SuppliedFromConfig => killed(state)
    }

  // The routee returned first by GetRoutees receives Kill. The two outputs
  // are the strategy's report and the error logged when the parent decides.
  pure def killed(state: Pool): Pool = {
    ...state,
    failed: 1,
    strategyCalls: if (state.mode == SuppliedReplacedWithDefault) 0 else 1,
    escalated: if (state.mode == SuppliedDoesNotEscalate) 0 else 1,
  }

  action killFirst = all {
    suppliedEscalator(pool.strategy),
    pool.failed == 0,
    pool' = routeeFails(pool, 0),
  }

  action suppliedDone = all {
    suppliedEscalator(pool.strategy),
    pool.failed == 1,
    pool' = pool,
  }

  action failFirst = all {
    not(suppliedEscalator(pool.strategy)),
    not(pool.routerStopped),
    pool.routees > 0,
    pool' = routeeFails(pool, 0),
  }

  action failLast = all {
    not(suppliedEscalator(pool.strategy)),
    not(pool.routerStopped),
    pool.routees > 0,
    pool' = routeeFails(pool, pool.routees - 1),
  }

  action idle = all {
    pool.routerStopped,
    pool' = { ...pool, restarted: 0 },
  }

  action step = any { grow, failFirst, failLast, idle, killFirst, suppliedDone }

  val suppliedStrategyReceivesKill = not(suppliedEscalator(pool.strategy)) or pool.strategyCalls == pool.failed
  val suppliedKillReachesParent = not(suppliedEscalator(pool.strategy)) or pool.escalated == pool.failed

  val poolLifecycleMatchesStrategy = all {
    pool.routees >= 0,
    pool.routerStopped == (pool.routees == 0),
    match pool.strategy {
      | DefaultEscalate => all {
          pool.routees == initialRoutees + pool.grown,
          pool.escalated == pool.failed,
          pool.restarted == 0 or pool.restarted == pool.routees,
        }
      | CustomRestart => all {
          pool.routees == initialRoutees + pool.grown,
          pool.escalated == 0,
          pool.restarted == 0 or pool.restarted == 1,
        }
      | CustomStop => all {
          pool.routees == initialRoutees + pool.grown - pool.failed,
          pool.escalated == 0,
          pool.restarted == 0,
        }
      | SuppliedDirect => pool.routees == 1
      | SuppliedFromConfig => pool.routees == 3
    },
  }

  val invariant = all { poolLifecycleMatchesStrategy, suppliedStrategyReceivesKill, suppliedKillReachesParent }

  run poolEscalatesTest =
    initDefaultEscalate
      .then(failFirst).expect(invariant and pool.escalated == 1 and pool.restarted == 3 and not(pool.routerStopped))
      .then(grow).expect(invariant and pool.restarted == 0 and pool.routees == 4)
      .then(failLast).expect(invariant and pool.escalated == 2 and pool.restarted == 4)
      .then(failFirst).expect(invariant and pool.escalated == 3 and pool.restarted == 4)

  run customRestartTest =
    initCustomRestart
      .then(failFirst).expect(invariant and pool.escalated == 0 and pool.restarted == 1 and pool.routees == 3)
      .then(grow).expect(invariant and pool.restarted == 0 and pool.routees == 4)
      .then(failLast).expect(invariant and pool.escalated == 0 and pool.restarted == 1 and pool.routees == 4)
      .then(failFirst).expect(invariant and pool.escalated == 0 and pool.restarted == 1 and pool.routees == 4)

  run customStopRemovesAndStopsRouterTest =
    initCustomStop
      .then(failFirst).expect(invariant and pool.routees == 2 and pool.restarted == 0 and not(pool.routerStopped))
      .then(grow).expect(invariant and pool.routees == 3 and not(pool.routerStopped))
      .then(failLast).expect(invariant and pool.routees == 2 and not(pool.routerStopped))
      .then(failFirst).expect(invariant and pool.routees == 1 and not(pool.routerStopped))
      .then(failLast).expect(invariant and pool.routees == 0 and pool.routerStopped)
      .then(idle).expect(invariant and pool.routees == 0 and pool.routerStopped)

  run restartInPoolTest =
    initRestartInPool
      .then(failFirst).expect(not(invariant) and pool.escalated == 0 and pool.restarted == 1)

  run grownRestartsAloneTest =
    initGrownRestartsAlone
      .then(failFirst).expect(invariant and pool.restarted == 3)
      .then(grow)
      .then(failLast).expect(not(invariant) and pool.escalated == 1 and pool.restarted == 1)

  run customRestartEscalatesTest =
    initCustomRestartEscalates
      .then(failFirst).expect(not(invariant) and pool.escalated == 1 and pool.restarted == 3)

  run customStopKeepsRouteeTest =
    initCustomStopKeepsRoutee
      .then(failFirst).expect(not(invariant) and pool.routees == 3 and pool.failed == 1)

  run customStopKeepsRouterAliveTest =
    initCustomStopKeepsRouterAlive
      .then(failFirst).expect(invariant and pool.routees == 2 and not(pool.routerStopped))
      .then(failFirst).expect(invariant and pool.routees == 1 and not(pool.routerStopped))
      .then(failLast).expect(not(invariant) and pool.routees == 0 and not(pool.routerStopped))

  run suppliedDirectEscalatesTest =
    initSuppliedDirect.expect(invariant and pool.routees == 1)
      .then(killFirst).expect(invariant and pool.strategyCalls == 1 and pool.escalated == 1)

  run suppliedFromConfigEscalatesTest =
    initSuppliedFromConfig.expect(invariant and pool.routees == 3)
      .then(killFirst).expect(invariant and pool.strategyCalls == 1 and pool.escalated == 1)

  run suppliedDirectDefaultTest =
    initSuppliedDirectDefault
      .then(killFirst).expect(not(invariant) and not(suppliedStrategyReceivesKill) and suppliedKillReachesParent)

  run suppliedFromConfigDefaultTest =
    initSuppliedFromConfigDefault
      .then(killFirst).expect(not(invariant) and not(suppliedStrategyReceivesKill) and suppliedKillReachesParent)

  run suppliedDirectSwallowedTest =
    initSuppliedDirectSwallowed
      .then(killFirst).expect(not(invariant) and suppliedStrategyReceivesKill and not(suppliedKillReachesParent))

  run suppliedFromConfigSwallowedTest =
    initSuppliedFromConfigSwallowed
      .then(killFirst).expect(not(invariant) and suppliedStrategyReceivesKill and not(suppliedKillReachesParent))
}
