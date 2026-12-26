// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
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
//
// The two watches that a cell takes on the thread of its caller (#3052).
//
// A pool makes and watches its first routees on the cell of its head. Its parent files it under its name
// after that, and then the head starts. The pool has two routees. The steps between `startPool` and the end
// of the start stand for the initial resize (`preSuperStart`), which runs behind the watches and before
// `super.start()`.
//
// `TestActorRef.watch` and `unwatch` call the cell of an actor that is not in a run. While a run has the
// cell out, the call registers nothing and says so, and `TestActorRef` calls again.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:69-73, actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-134, actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:316-348, actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:36-80, actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:126-132, testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:142, testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:151
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/DeathWatchSpec.scala:256-302
// Differences: none.
module pool_cell_watch_impl {
  import pool_cell_watch_rules as contract from "../boundary/pool_cell_watch_boundary"

  // fraktor-added: the number of routees of the pool.
  pure val ROUTEES = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:319-338
  type Pool = NoPool | Starting | Open | Refused

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:134-143
  type Life = NotMade | Running | Ended

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  // A message that is sent while the pool starts.
  type Early = NotSent | Held | Delivered | Lost

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:30
  type Link = NoWatch | PlainWatch | OwnMessageWatch

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:36-50
  // What the last call of a watch or an unwatch said. `CellOut`: a run has the cell, nothing is registered.
  type Answer = NotAsked | Taken | Conflict | CellOut

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:82-113
  // What the watcher was told at the end of its subject.
  type Notice = NoNotice | Confirmed | Unconfirmed | OwnMessage

  // fraktor-added: the pool, the watcher with its subject, and the contract state that they have to keep.
  type State = {
    pool: Pool,
    // Others find the pool by its path.
    found: bool,
    // The second routee. The first one stays, and takes the early message.
    routee: Life,
    // Both routees have the watch of the head.
    routeeWatched: bool,
    early: Early,
    // Notices of the routees among the suppressed dead letters.
    strayNotices: int,
    subject: Life,
    // What the cell of the watcher has for the subject.
    link: Link,
    // The subject has the watch of the watcher.
    subjectWatched: bool,
    answer: Answer,
    notice: Notice,
    watcherFailures: int,
    kept: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no pool, and a watcher and a subject that do not know each other.
  pure val initial: State = {
    pool: NoPool,
    found: false,
    routee: NotMade,
    routeeWatched: false,
    early: NotSent,
    strayNotices: 0,
    subject: Running,
    link: NoWatch,
    subjectWatched: false,
    answer: NotAsked,
    notice: NoNotice,
    watcherFailures: 0,
    kept: contract::initial,
  }

  // fraktor-added: tells the contract whether others find the pool.
  pure def seen(s: State): State = { ...s, kept: contract::poolSeen(s.kept, s.found, s.routeeWatched) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:36-50
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:126-132
  // `watch(subject)` on the cell of the watcher.
  pure def watchedOnCell(s: State): State =
    if (s.link == OwnMessageWatch) { ...s, answer: Conflict }
    else {
      ...s,
      link: PlainWatch,
      subjectWatched: true,
      answer: Taken,
      kept: contract::returned(s.kept, true),
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:68-80
  // `unwatch(subject)` on the cell of the watcher. A subject that has ended keeps nothing.
  pure def unwatchedOnCell(s: State): State = {
    ...s,
    link: NoWatch,
    subjectWatched: s.subjectWatched and s.subject == Ended,
    answer: Taken,
    kept: contract::returned(s.kept, true),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:100-116
  // What the watcher is told when it runs behind the end of its subject.
  pure def toldOf(s: State): Notice =
    match s.link {
      | NoWatch => s.notice
      | PlainWatch => if (s.subjectWatched) Confirmed else Unconfirmed
      | OwnMessageWatch => OwnMessage
    }

  // fraktor-added: no pool, and a watcher and a subject that do not know each other.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-124
  // The head makes and watches its routees, and its initial resize begins.
  action startPool: bool = all {
    state.pool == NoPool,
    state' = seen({ ...state, pool: Starting, routee: Running, routeeWatched: true }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:134-143
  // The second routee ends while the pool starts.
  action endRoutee: bool = all {
    state.pool == Starting,
    state.routee == Running,
    state' = { ...state, routee: Ended, kept: contract::ended(state.kept, state.routeeWatched) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:195
  // The unstarted cell keeps a message that somebody sends to the pool.
  action tellPool: bool = all {
    state.pool == Starting,
    state.early == NotSent,
    state' = { ...state, early: Held },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:129-130
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:129-131
  // The parent files the pool, the head starts, and what was kept is routed.
  action finishStart: bool = all {
    state.pool == Starting,
    state' = seen({
      ...state,
      pool: Open,
      found: true,
      routeeWatched: true,
      early: if (state.early == Held) Delivered else state.early,
    }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:335-337
  // The initial resize throws, so the pool is never filed and its head never runs.
  action refuseStart: bool = all {
    state.pool == Starting,
    state' = { ...state, pool: Refused, kept: contract::refused(state.kept, 0) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:142
  action watchDirectly: bool = all {
    state.subject == Running,
    state' = watchedOnCell(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:151
  action unwatchDirectly: bool = all {
    state.answer != NotAsked,
    state' = unwatchedOnCell(state),
  }

  // fraktor-added: a run has the cell out, so the call from inside it registers nothing and says so.
  action watchInRun: bool = all {
    state.subject == Running,
    state' = { ...state, answer: CellOut },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:52-66
  // The watcher itself watches its subject with a message of its own.
  action watchWithMessage: bool = all {
    state.subject == Running,
    state.link == NoWatch,
    state' = { ...state, link: OwnMessageWatch, subjectWatched: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:134-143
  // The subject ends. The watcher has not run since.
  action endSubject: bool = all {
    state.subject == Running,
    state' = {
      ...state,
      subject: Ended,
      kept: contract::ended(state.kept, state.link == NoWatch or state.subjectWatched),
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:100-113
  action runWatcher: bool = all {
    state.subject == Ended,
    state' = { ...state, link: NoWatch, notice: toldOf(state) },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    startPool,
    endRoutee,
    tellPool,
    finishStart,
    refuseStart,
    watchDirectly,
    unwatchDirectly,
    watchInRun,
    watchWithMessage,
    endSubject,
    runWatcher,
  }

  // fraktor-added: negative control, a head that gets the watches of its routees as messages.
  action mutantQueueWatchAfterInstall: bool = all {
    state.pool == NoPool,
    state' = seen({ ...state, pool: Starting, routee: Running }),
  }

  // fraktor-added: negative control, a pool that is filed under its name before its routees are watched.
  action mutantPublishBeforeRoutees: bool = all {
    state.pool == NoPool,
    state' = {
      ...state,
      pool: Starting,
      found: true,
      routee: Running,
      routeeWatched: true,
      kept: contract::poolSeen(state.kept, true, false),
    },
  }

  // fraktor-added: negative control, a refused start whose queued watches are answered from the dead letters.
  action mutantRefusalAnswersWatches: bool = all {
    state.pool == Starting,
    state' = {
      ...state,
      pool: Refused,
      strayNotices: ROUTEES,
      kept: contract::refused(state.kept, ROUTEES),
    },
  }

  // fraktor-added: negative control, a message that finds a router without routees.
  action mutantLosesEarlyMessage: bool = all {
    state.pool == Starting,
    state.early == NotSent,
    state' = { ...state, early: Lost, kept: contract::messageLost(state.kept) },
  }

  // fraktor-added: negative control, a direct watch that only queues a message for the watcher.
  action mutantTestRefWatchByMessage: bool = all {
    state.subject == Running,
    state.link == NoWatch,
    state' = { ...state, link: PlainWatch, answer: Taken, kept: contract::returned(state.kept, false) },
  }

  // fraktor-added: negative control, a conflicting watch that fails the actor and not the caller.
  action mutantConflictFailsWatcher: bool = all {
    state.subject == Running,
    state.link == OwnMessageWatch,
    state' = {
      ...state,
      answer: Taken,
      watcherFailures: state.watcherFailures + 1,
      kept: contract::watcherFailed(state.kept),
    },
  }

  // fraktor-added: negative control, a direct unwatch that only queues a message for the watcher.
  action mutantTestRefUnwatchByMessage: bool = all {
    state.subject == Running,
    state.link != NoWatch,
    state' = { ...state, link: NoWatch, answer: Taken, kept: contract::returned(state.kept, false) },
  }

  // fraktor-added: negative control, a watch that is said to be taken while a run has the cell out.
  action mutantRunWatchIsTaken: bool = all {
    state.subject == Running,
    state.link == NoWatch,
    state' = { ...state, answer: Taken, kept: contract::returned(state.kept, false) },
  }

  // fraktor-added: the model with a head that gets the watches of its routees as messages.
  action mutantQueueWatchAfterInstallStep: bool = any {
    mutantQueueWatchAfterInstall, endRoutee, tellPool, finishStart, refuseStart, watchDirectly, unwatchDirectly, watchInRun, watchWithMessage, endSubject, runWatcher
  }

  // fraktor-added: the model with a pool that is filed under its name before its routees are watched.
  action mutantPublishBeforeRouteesStep: bool = any {
    mutantPublishBeforeRoutees, endRoutee, tellPool, finishStart, refuseStart, watchDirectly, unwatchDirectly, watchInRun, watchWithMessage, endSubject, runWatcher
  }

  // fraktor-added: the model with a refused start whose queued watches are answered from the dead letters.
  action mutantRefusalAnswersWatchesStep: bool = any {
    startPool, endRoutee, tellPool, finishStart, mutantRefusalAnswersWatches, watchDirectly, unwatchDirectly, watchInRun, watchWithMessage, endSubject, runWatcher
  }

  // fraktor-added: the model with a message that finds a router without routees.
  action mutantLosesEarlyMessageStep: bool = any {
    startPool, endRoutee, mutantLosesEarlyMessage, finishStart, refuseStart, watchDirectly, unwatchDirectly, watchInRun, watchWithMessage, endSubject, runWatcher
  }

  // fraktor-added: the model with a direct watch that only queues a message for the watcher.
  action mutantTestRefWatchByMessageStep: bool = any {
    startPool, endRoutee, tellPool, finishStart, refuseStart, mutantTestRefWatchByMessage, unwatchDirectly, watchInRun, watchWithMessage, endSubject, runWatcher
  }

  // fraktor-added: the model with a conflicting watch that fails the actor and not the caller.
  action mutantConflictFailsWatcherStep: bool = any {
    startPool, endRoutee, tellPool, finishStart, refuseStart, mutantConflictFailsWatcher, unwatchDirectly, watchInRun, watchWithMessage, endSubject, runWatcher
  }

  // fraktor-added: the model with a direct unwatch that only queues a message for the watcher.
  action mutantTestRefUnwatchByMessageStep: bool = any {
    startPool, endRoutee, tellPool, finishStart, refuseStart, watchDirectly, mutantTestRefUnwatchByMessage, watchInRun, watchWithMessage, endSubject, runWatcher
  }

  // fraktor-added: the model with a watch that is said to be taken while a run has the cell out.
  action mutantRunWatchIsTakenStep: bool = any {
    startPool, endRoutee, tellPool, finishStart, refuseStart, watchDirectly, unwatchDirectly, mutantRunWatchIsTaken, watchWithMessage, endSubject, runWatcher
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:321-348
  // Others find a pool only when its routees are watched and its start has not been refused.
  val foundOnlyWhenOpen: bool = state.found iff state.pool == Open

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:36-50
  // A live subject has the watch of its watcher exactly when the cell of the watcher has it.
  val bothSidesAgree: bool = state.subject == Running implies (state.subjectWatched iff state.link != NoWatch)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:134-143
  // An actor that was there when it was watched is confirmed.
  val endsAreConfirmed: bool = state.notice != Unconfirmed

  // fraktor-added: the contract and the three rules above.
  val invariant: bool = and {
    contract::contractHolds(state.kept),
    foundOnlyWhenOpen,
    bothSidesAgree,
    endsAreConfirmed,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130
  run aPoolIsFoundOnceItHasStartedTest = init
    .then(startPool).expect(state.routeeWatched and not(state.found) and invariant)
    .then(endRoutee).then(tellPool).then(finishStart)
    .expect(state.found and state.early == Delivered and state.strayNotices == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:335-337
  run aRefusedPoolLeavesNoNoticesTest = init
    .then(startPool).then(tellPool).then(refuseStart)
    .expect(not(state.found) and state.early == Held and state.strayNotices == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:142
  run aDirectWatchIsInPlaceTest = init
    .then(watchDirectly).expect(state.subjectWatched and state.answer == Taken and invariant)
    .then(endSubject).then(runWatcher).expect(state.notice == Confirmed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/DeathWatchSpec.scala:267-290
  run anUnwatchBehindTheEndTakesTheNoticeBackTest = init
    .then(watchDirectly).then(endSubject).then(unwatchDirectly).then(runWatcher)
    .expect(state.notice == NoNotice and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:126-132
  run aConflictFailsTheCallerTest = init
    .then(watchWithMessage).then(watchDirectly)
    .expect(state.answer == Conflict and state.watcherFailures == 0 and invariant)
    .then(endSubject).then(runWatcher).expect(state.notice == OwnMessage and invariant)

  // fraktor-added: a call during a run registers nothing.
  run aWatchInARunIsNotTakenTest = init
    .then(watchInRun).expect(state.answer == CellOut and not(state.subjectWatched) and invariant)

  // fraktor-added: the negative control breaks the contract.
  run mutantQueueWatchAfterInstallTest = init.then(mutantQueueWatchAfterInstall).then(endRoutee)
    .expect(not(contract::contractHolds(state.kept)) and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantPublishBeforeRouteesTest = init.then(mutantPublishBeforeRoutees)
    .expect(not(contract::contractHolds(state.kept)) and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantRefusalAnswersWatchesTest = init.then(startPool).then(mutantRefusalAnswersWatches)
    .expect(not(contract::contractHolds(state.kept)) and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantLosesEarlyMessageTest = init.then(startPool).then(mutantLosesEarlyMessage)
    .expect(not(contract::contractHolds(state.kept)) and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantTestRefWatchByMessageTest = init.then(mutantTestRefWatchByMessage)
    .expect(not(contract::contractHolds(state.kept)) and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantConflictFailsWatcherTest = init.then(watchWithMessage).then(mutantConflictFailsWatcher)
    .expect(not(contract::contractHolds(state.kept)) and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantTestRefUnwatchByMessageTest = init.then(watchDirectly).then(mutantTestRefUnwatchByMessage)
    .expect(not(contract::contractHolds(state.kept)) and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantRunWatchIsTakenTest = init.then(mutantRunWatchIsTaken)
    .expect(not(contract::contractHolds(state.kept)) and not(invariant))
}
