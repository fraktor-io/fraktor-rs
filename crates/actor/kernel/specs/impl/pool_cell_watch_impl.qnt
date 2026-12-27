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
// A pool makes and watches its two first routees on the cell of its head. The steps between `startPool` and
// the end of the start stand for the initial resize (`preSuperStart`), which runs behind the watches and
// before `super.start()`. `provider.actorOf` then starts the head and routes what the pool was sent
// meanwhile (`cell.start()`, `u.replaceWith(cell)`), and `initChild` files the pool under its name.
// `finishStart` is all three. `routeHeld` ends before the third: the head runs and a routee has what was kept,
// and others do not find the pool yet. `filePool` is the third alone. The head of a pool that does not start keeps its `UnstartedCell`, which only
// queues what comes for it. So the end of a routee reaches nobody, whether it comes before the refusal or
// after it.
//
// `TestActorRef.watch` and `unwatch` call the cell of an actor that is at rest, that calls them itself while
// it handles a message, or that handles a message on another thread. All three are the same call.
// An `unwatch` on another thread can also come while the run of the watcher has taken the watch out and
// its mailbox has not got the notice yet (`takeEnd`). It takes that notice back.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:69-73, actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-134, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:144, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:292-303, actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:316-350, actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:36-80, actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:126-132, testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:142, testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:151
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/DeathWatchSpec.scala:256-302
// Differences: a forced end of the system can refuse a pool that
// starts (`refuseFiling`). Pekko has no such end (#102). fraktor notes what the watcher is still to be told
// in the same step that takes the watch out. Pekko does it behind the `tell`, without a lock
// (`DeathWatch.scala:104-112`), so there an `unwatch` in between is lost.
module pool_cell_watch_impl {
  import pool_cell_watch_rules as contract from "../boundary/pool_cell_watch_boundary"

  // fraktor-added: the number of routees of the pool.
  pure val ROUTEES = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:319-338
  type Pool = NoPool | Starting | Started | Open | Refused

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:134-143
  type Life = NotMade | Running | Ended

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  // A message that is sent while the pool starts.
  type Early = NotSent | Held | Delivered | Lost

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:30
  type Link = NoWatch | PlainWatch | OwnMessageWatch

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:36-50
  // What the last call of a watch or an unwatch said.
  type Answer = NotAsked | Taken | Conflict

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:82-113
  // What the watcher was told at the end of its subject.
  type Notice = NoNotice | Confirmed | Unconfirmed | OwnMessage

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:104-112
  // Whether a run of the watcher has taken the watch out, and what it is still to tell.
  type Handover = NoHandover | HandingOver(Notice)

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
    // The notice that is on its way into the mailbox of the watcher.
    handover: Handover,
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
    handover: NoHandover,
    watcherFailures: 0,
    kept: contract::initial,
  }

  // fraktor-added: tells the contract whether others find the pool.
  pure def seen(s: State): State = { ...s, kept: contract::poolSeen(s.kept, s.found, s.routeeWatched and s.pool == Open) }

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
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:292-303
  // The second routee ends, while the pool starts or later. The cell of a refused head only queues the notice.
  action endRoutee: bool = all {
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
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:130-131
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:348
  // The head starts, what was kept is routed, and the parent files the pool.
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:130-131
  // The head starts and what was kept is routed. A routee has the message, and the call has not returned.
  action routeHeld: bool = all {
    state.pool == Starting,
    state.early == Held,
    state' = seen({ ...state, pool: Started, early: Delivered }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:348
  // The parent files the pool that has started.
  action filePool: bool = all {
    state.pool == Started,
    state' = seen({ ...state, pool: Open, found: true }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:335-337
  // The initial resize throws, so the pool is never filed and its head never runs.
  action refuseStart: bool = all {
    state.pool == Starting,
    state' = { ...state, pool: Refused, kept: contract::noticesLeft(state.kept, 0) },
  }

  // fraktor-added: the system of the pool is ended by force meanwhile, so nobody files the pool, and its
  // routees are stopped. Pekko has no such end (#102).
  action refuseFiling: bool = all {
    state.pool == Starting,
    state' = {
      ...state,
      pool: Refused,
      routee: Ended,
      kept: contract::noticesLeft(contract::ended(state.kept, state.routeeWatched), 0),
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:142
  // The watcher is at rest.
  action watchDirectly: bool = all {
    state.subject == Running,
    state' = watchedOnCell(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:151
  // The watcher is at rest.
  action unwatchDirectly: bool = all {
    state.answer != NotAsked,
    state.handover == NoHandover,
    state' = unwatchedOnCell(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:142
  // The watcher calls while it handles a message.
  action watchInRun: bool = all {
    state.subject == Running,
    state' = watchedOnCell(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:151
  // The watcher calls while it handles a message.
  action unwatchInRun: bool = all {
    state.answer != NotAsked,
    state.handover == NoHandover,
    state' = unwatchedOnCell(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:142
  // Another thread calls while the watcher handles a message.
  action watchBesideRun: bool = all {
    state.subject == Running,
    state' = watchedOnCell(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:151
  // Another thread calls while the watcher handles a message.
  action unwatchBesideRun: bool = all {
    state.answer != NotAsked,
    state.handover == NoHandover,
    state' = unwatchedOnCell(state),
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
    state.handover == NoHandover,
    state' = { ...state, link: NoWatch, notice: toldOf(state) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:100-112
  // The run of the watcher takes the watch out, and its mailbox has not got the notice yet.
  action takeEnd: bool = all {
    state.subject == Ended,
    state.link != NoWatch,
    state.handover == NoHandover,
    state' = { ...state, link: NoWatch, handover: HandingOver(toldOf(state)) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:151
  // Another thread calls while the notice is on its way into the mailbox.
  action unwatchBesideHandover: bool = all {
    state.answer != NotAsked,
    state.handover != NoHandover,
    state' = { ...unwatchedOnCell(state), handover: HandingOver(NoNotice) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:82-98
  // The mailbox gets the notice, and the watcher is told if nobody has taken the notice back.
  action finishHandover: bool = all {
    state.handover != NoHandover,
    state' = {
      ...state,
      handover: NoHandover,
      notice: match state.handover {
        | HandingOver(notice) => notice
        | NoHandover => state.notice
      },
    },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    startPool,
    endRoutee,
    tellPool,
    finishStart,
    routeHeld,
    filePool,
    refuseStart,
    refuseFiling,
    watchDirectly,
    unwatchDirectly,
    watchInRun,
    unwatchInRun,
    watchBesideRun,
    unwatchBesideRun,
    watchWithMessage,
    endSubject,
    runWatcher,
    takeEnd,
    unwatchBesideHandover,
    finishHandover,
  }

  // fraktor-added: only what leads to a notice on its way, which few walks of `step` reach.
  action handoverStep: bool = any {
    watchDirectly, watchWithMessage, endSubject, takeEnd, unwatchBesideHandover, finishHandover
  }

  // fraktor-added: only the start of a pool, whose single steps few walks of `step` reach.
  action startStep: bool = any {
    startPool, endRoutee, tellPool, routeHeld, filePool, refuseStart, watchDirectly, unwatchDirectly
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

  // fraktor-added: negative control, a pool that is filed under its name before its head starts.
  action mutantFileBeforeStart: bool = all {
    state.pool == Starting,
    state.early == Held,
    state' = seen({ ...state, pool: Started, found: true, early: Delivered }),
  }

  // fraktor-added: negative control, a refused start whose queued watches are answered from the dead letters.
  action mutantRefusalAnswersWatches: bool = all {
    state.pool == Starting,
    state' = {
      ...state,
      pool: Refused,
      strayNotices: ROUTEES,
      kept: contract::noticesLeft(state.kept, ROUTEES),
    },
  }

  // fraktor-added: negative control, a refused head whose routee ends later, and nobody takes the notice.
  action mutantLateEndLeavesNotice: bool = all {
    state.pool == Refused,
    state.routee == Running,
    state' = {
      ...state,
      routee: Ended,
      strayNotices: state.strayNotices + 1,
      kept: contract::noticesLeft(state.kept, 1),
    },
  }

  // fraktor-added: negative control, a pool that nobody files, whose routees leave their notices.
  action mutantRefusedFilingLeavesNotices: bool = all {
    state.pool == Starting,
    state' = {
      ...state,
      pool: Refused,
      routee: Ended,
      strayNotices: ROUTEES,
      kept: contract::noticesLeft(state.kept, ROUTEES),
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

  // fraktor-added: negative control, a watch that is said to be taken in a run and is lost.
  action mutantRunWatchIsLost: bool = all {
    state.subject == Running,
    state.link == NoWatch,
    state' = { ...state, answer: Taken, kept: contract::returned(state.kept, false) },
  }

  // fraktor-added: negative control, an unwatch that is said to be taken beside a run and is lost.
  action mutantBesideRunUnwatchIsLost: bool = all {
    state.subject == Running,
    state.answer != NotAsked,
    state.link != NoWatch,
    state' = { ...state, answer: Taken, kept: contract::returned(state.kept, false) },
  }

  // fraktor-added: negative control, an unwatch that comes too early for the notice on its way.
  action mutantHandoverUnwatchIsLost: bool = all {
    state.answer != NotAsked,
    match state.handover {
      | HandingOver(notice) => notice != NoNotice
      | NoHandover => false
    },
    state' = { ...state, answer: Taken, kept: contract::returned(state.kept, false) },
  }

  // fraktor-added: the model with a head that gets the watches of its routees as messages.
  action mutantQueueWatchAfterInstallStep: bool = any {
    mutantQueueWatchAfterInstall, endRoutee, tellPool, finishStart, routeHeld, filePool, refuseStart, refuseFiling, watchDirectly, unwatchDirectly, watchInRun, unwatchInRun, watchBesideRun, unwatchBesideRun, watchWithMessage, endSubject, runWatcher, takeEnd, unwatchBesideHandover, finishHandover
  }

  // fraktor-added: the model with a pool that is filed under its name before its routees are watched.
  action mutantPublishBeforeRouteesStep: bool = any {
    mutantPublishBeforeRoutees, endRoutee, tellPool, finishStart, routeHeld, filePool, refuseStart, refuseFiling, watchDirectly, unwatchDirectly, watchInRun, unwatchInRun, watchBesideRun, unwatchBesideRun, watchWithMessage, endSubject, runWatcher, takeEnd, unwatchBesideHandover, finishHandover
  }

  // fraktor-added: `startStep` with a pool that is filed under its name before its head starts.
  action mutantFileBeforeStartStep: bool = any {
    startPool, endRoutee, tellPool, mutantFileBeforeStart, filePool, refuseStart, watchDirectly, unwatchDirectly
  }

  // fraktor-added: the model with a refused start whose queued watches are answered from the dead letters.
  action mutantRefusalAnswersWatchesStep: bool = any {
    startPool, endRoutee, tellPool, finishStart, routeHeld, filePool, mutantRefusalAnswersWatches, refuseFiling, watchDirectly, unwatchDirectly, watchInRun, unwatchInRun, watchBesideRun, unwatchBesideRun, watchWithMessage, endSubject, runWatcher, takeEnd, unwatchBesideHandover, finishHandover
  }

  // fraktor-added: the model with a refused head whose routee ends later, and nobody takes the notice.
  action mutantLateEndLeavesNoticeStep: bool = any {
    startPool, mutantLateEndLeavesNotice, tellPool, finishStart, routeHeld, filePool, refuseStart, refuseFiling, watchDirectly, unwatchDirectly, watchInRun, unwatchInRun, watchBesideRun, unwatchBesideRun, watchWithMessage, endSubject, runWatcher, takeEnd, unwatchBesideHandover, finishHandover
  }

  // fraktor-added: the model with a pool that nobody files, whose routees leave their notices.
  action mutantRefusedFilingLeavesNoticesStep: bool = any {
    startPool, endRoutee, tellPool, finishStart, routeHeld, filePool, refuseStart, mutantRefusedFilingLeavesNotices, watchDirectly, unwatchDirectly, watchInRun, unwatchInRun, watchBesideRun, unwatchBesideRun, watchWithMessage, endSubject, runWatcher, takeEnd, unwatchBesideHandover, finishHandover
  }

  // fraktor-added: the model with a message that finds a router without routees.
  action mutantLosesEarlyMessageStep: bool = any {
    startPool, endRoutee, mutantLosesEarlyMessage, finishStart, routeHeld, filePool, refuseStart, refuseFiling, watchDirectly, unwatchDirectly, watchInRun, unwatchInRun, watchBesideRun, unwatchBesideRun, watchWithMessage, endSubject, runWatcher, takeEnd, unwatchBesideHandover, finishHandover
  }

  // fraktor-added: the model with a direct watch that only queues a message for the watcher.
  action mutantTestRefWatchByMessageStep: bool = any {
    startPool, endRoutee, tellPool, finishStart, routeHeld, filePool, refuseStart, refuseFiling, mutantTestRefWatchByMessage, unwatchDirectly, watchInRun, unwatchInRun, watchBesideRun, unwatchBesideRun, watchWithMessage, endSubject, runWatcher, takeEnd, unwatchBesideHandover, finishHandover
  }

  // fraktor-added: the model with a conflicting watch that fails the actor and not the caller.
  action mutantConflictFailsWatcherStep: bool = any {
    startPool, endRoutee, tellPool, finishStart, routeHeld, filePool, refuseStart, refuseFiling, mutantConflictFailsWatcher, unwatchDirectly, watchInRun, unwatchInRun, watchBesideRun, unwatchBesideRun, watchWithMessage, endSubject, runWatcher, takeEnd, unwatchBesideHandover, finishHandover
  }

  // fraktor-added: the model with a direct unwatch that only queues a message for the watcher.
  action mutantTestRefUnwatchByMessageStep: bool = any {
    startPool, endRoutee, tellPool, finishStart, routeHeld, filePool, refuseStart, refuseFiling, watchDirectly, mutantTestRefUnwatchByMessage, watchInRun, unwatchInRun, watchBesideRun, unwatchBesideRun, watchWithMessage, endSubject, runWatcher, takeEnd, unwatchBesideHandover, finishHandover
  }

  // fraktor-added: the model with a watch that is said to be taken in a run and is lost.
  action mutantRunWatchIsLostStep: bool = any {
    startPool, endRoutee, tellPool, finishStart, routeHeld, filePool, refuseStart, refuseFiling, watchDirectly, unwatchDirectly, mutantRunWatchIsLost, unwatchInRun, watchBesideRun, unwatchBesideRun, watchWithMessage, endSubject, runWatcher, takeEnd, unwatchBesideHandover, finishHandover
  }

  // fraktor-added: the model with an unwatch that is said to be taken beside a run and is lost.
  action mutantBesideRunUnwatchIsLostStep: bool = any {
    startPool, endRoutee, tellPool, finishStart, routeHeld, filePool, refuseStart, refuseFiling, watchDirectly, unwatchDirectly, watchInRun, unwatchInRun, watchBesideRun, mutantBesideRunUnwatchIsLost, watchWithMessage, endSubject, runWatcher, takeEnd, unwatchBesideHandover, finishHandover
  }

  // fraktor-added: `handoverStep` with an unwatch that comes too early for the notice on its way.
  action mutantHandoverUnwatchIsLostStep: bool = any {
    watchDirectly, watchWithMessage, endSubject, takeEnd, mutantHandoverUnwatchIsLost, finishHandover
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:321-348
  // Others find a pool only when its routees are watched, its head has started and what it kept is routed.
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:130-131
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:348
  run aPoolRoutesWhatItKeptBeforeItIsFoundTest = init
    .then(startPool).then(tellPool).then(routeHeld)
    .expect(not(state.found) and state.early == Delivered and invariant)
    .then(endRoutee).then(filePool).expect(state.found and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:292-303
  run aRefusedPoolLeavesNoNoticesTest = init
    .then(startPool).then(tellPool).then(refuseStart)
    .expect(not(state.found) and state.early == Held and state.strayNotices == 0 and invariant)
    .then(endRoutee).expect(state.routee == Ended and state.strayNotices == 0 and invariant)

  // fraktor-added: a pool that nobody files ends its routees and leaves no notices.
  run aPoolThatNobodyFilesLeavesNoNoticesTest = init
    .then(startPool).then(refuseFiling)
    .expect(not(state.found) and state.routee == Ended and state.strayNotices == 0 and invariant)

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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala:142-151
  run aWatchDuringARunIsInPlaceTest = init
    .then(watchInRun).expect(state.subjectWatched and state.answer == Taken and invariant)
    .then(unwatchBesideRun).expect(not(state.subjectWatched) and invariant)
    .then(watchBesideRun).expect(state.subjectWatched and invariant)
    .then(endSubject).then(unwatchInRun).then(runWatcher).expect(state.notice == NoNotice and invariant)

  // fraktor-added: an unwatch between the end of the watch and the notice takes the notice back.
  run anUnwatchBesideTheHandoverTakesTheNoticeBackTest = init
    .then(watchDirectly).then(endSubject).then(takeEnd).then(unwatchBesideHandover).then(finishHandover)
    .expect(state.notice == NoNotice and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:100-112
  run aHandoverThatNobodyTakesBackTellsTheWatcherTest = init
    .then(watchWithMessage).then(endSubject).then(takeEnd).then(finishHandover)
    .expect(state.notice == OwnMessage and invariant)

  // fraktor-added: the negative control breaks the contract.
  run mutantQueueWatchAfterInstallTest = init.then(mutantQueueWatchAfterInstall).then(endRoutee)
    .expect(not(contract::contractHolds(state.kept)) and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantPublishBeforeRouteesTest = init.then(mutantPublishBeforeRoutees)
    .expect(not(contract::contractHolds(state.kept)) and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantFileBeforeStartTest = init.then(startPool).then(tellPool).then(mutantFileBeforeStart)
    .expect(not(contract::contractHolds(state.kept)) and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantRefusalAnswersWatchesTest = init.then(startPool).then(mutantRefusalAnswersWatches)
    .expect(not(contract::contractHolds(state.kept)) and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantLateEndLeavesNoticeTest = init.then(startPool).then(refuseStart).then(mutantLateEndLeavesNotice)
    .expect(not(contract::contractHolds(state.kept)) and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantRefusedFilingLeavesNoticesTest = init.then(startPool).then(mutantRefusedFilingLeavesNotices)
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
  run mutantRunWatchIsLostTest = init.then(mutantRunWatchIsLost)
    .expect(not(contract::contractHolds(state.kept)) and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantBesideRunUnwatchIsLostTest = init.then(watchDirectly).then(mutantBesideRunUnwatchIsLost)
    .expect(not(contract::contractHolds(state.kept)) and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantHandoverUnwatchIsLostTest = init
    .then(watchDirectly).then(endSubject).then(takeEnd).then(mutantHandoverUnwatchIsLost)
    .expect(not(contract::contractHolds(state.kept)) and not(invariant))
}
