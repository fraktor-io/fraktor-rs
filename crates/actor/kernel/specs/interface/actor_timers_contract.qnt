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
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Clean-room Quint model of classic actor `Timers` (#1540), written solely from
// Apache Pekko v2.0.0:
// - `actor/src/main/scala/org/apache/pekko/actor/Timers.scala`
// - `actor/src/main/scala/org/apache/pekko/actor/dungeon/TimerSchedulerImpl.scala`
// - `actor/src/main/scala/org/apache/pekko/actor/Stash.scala`
// - `actor-tests/src/test/scala/org/apache/pekko/actor/TimerSpec.scala`
//
// Design memo: `docs/design/issue-1540-actor-timers-qnt.md`.
module actor_timers {
  type TimerKey = str

  type Payload =
    | Tick(int)
    | TickWithoutTimeout
    | Scheduled
    | PoisonPill

  type TimerEnvelope = {
    key: TimerKey,
    gen: int,
    owner: int,
    influencesTimeout: bool,
  }

  type Envelope =
    | TimerEnv(TimerEnvelope)
    | PlainEnv(Payload)

  type TimerTask = OncePending | OnceEnqueued | Repeating

  // One slot per key of KEYS; `active` says whether the key holds a registered timer.
  type TimerEntry = {
    active: bool,
    payload: Payload,
    task: TimerTask,
    gen: int,
  }

  type PreRestartRecord = {
    timerActive: bool,
    unwrapped: bool,
  }

  type PostStopRecord = {
    timerActive: bool,
  }

  // "Fixed", or the name of a broken mode: "BugIgnoreOwner", "BugIgnoreGen",
  // "BugKeepSingleActive", "BugSkipCancelOnRestart", "BugSkipCancelOnStop",
  // "BugPassWrappedOnFail", "BugStashWrappedTimer", "BugRefireSingleTask" or
  // "BugLoseTimeoutMarker". A misspelt name breaks nothing, so its negative control fails.
  type Mode = str

  type World = {
    alive: bool,
    owner: int,
    timerGen: int,
    timers: TimerKey -> TimerEntry,
    // The stash and the mailbox. `held[0..stashed)` is the stash, and the mailbox is
    // `held[stashed..)`, the envelopes unstashAll put back, followed by `enqueued`,
    // the timer envelopes enqueued after them. A timer enqueues at the back and an
    // envelope enters `held` only when stashed, so the mailbox keeps this shape, and
    // unstashing only moves the border of the stash.
    held: List[Envelope],
    stashed: int,
    enqueued: List[TimerEnvelope],
    stashing: bool,
    // The payloads receive took, as their number and the latest one. A step adds
    // at most one, so the pairs along a trace give the list of payloads, and an
    // invariant on the latest one, checked in every state, holds for each of them.
    deliveredCount: int,
    lastDelivered: Payload,
    discarded: int,
    // What preRestart and postStop saw, kept the same way.
    preRestarts: int,
    lastPreRestart: PreRestartRecord,
    postStops: int,
    lastPostStop: PostStopRecord,
    autoStopped: bool,
    staleAccepted: bool,
    singleKeptActive: bool,
    singleRefired: bool,
    timeoutMarkerLost: bool,
    timerDeadlineRearms: int,
  }

  pure val KEYS: Set[TimerKey] = Set("T", "A")
  pure val MAX_MAILBOX: int = 4
  pure val NO_TIMER: TimerEntry = { active: false, payload: Scheduled, task: OncePending, gen: 0 }
  pure val NO_TIMERS: TimerKey -> TimerEntry = KEYS.mapBy(_ => NO_TIMER)

  // The mode the spec runs in. The negative controls run the actions that a broken
  // mode changes through their `...In(mode)` forms, and the mutants of the fixture
  // (scripts/quint_fixtures/actor_timers.py) set this value. As a constant string
  // rather than a part of the state or a variant, Apalache folds each comparison with
  // a broken mode and drops that mode's branches from what it checks.
  pure val MODE: Mode = "Fixed"

  var w: World

  pure val INITIAL_WORLD: World = {
    alive: true,
    owner: 1,
    timerGen: 0,
    timers: NO_TIMERS,
    held: List(),
    stashed: 0,
    enqueued: List(),
    stashing: false,
    deliveredCount: 0,
    lastDelivered: Scheduled,
    discarded: 0,
    preRestarts: 0,
    lastPreRestart: { timerActive: false, unwrapped: true },
    postStops: 0,
    lastPostStop: { timerActive: false },
    autoStopped: false,
    staleAccepted: false,
    singleKeptActive: false,
    singleRefired: false,
    timeoutMarkerLost: false,
    timerDeadlineRearms: 0,
  }

  pure def isActive(m: TimerKey -> TimerEntry, key: TimerKey): bool = m.get(key).active

  pure def anyActive(m: TimerKey -> TimerEntry): bool = KEYS.exists(k => isActive(m, k))

  pure def removeKey(m: TimerKey -> TimerEntry, key: TimerKey): TimerKey -> TimerEntry =
    m.set(key, NO_TIMER)

  pure def tailOf(xs: List[a]): List[a] =
    if (xs.length() <= 1) List() else xs.slice(1, xs.length())

  pure def mailboxLength(world: World): int = world.held.length() - world.stashed + world.enqueued.length()

  pure def frontIsHeld(world: World): bool = world.stashed < world.held.length()

  pure def frontOf(world: World): Envelope =
    if (frontIsHeld(world)) world.held[world.stashed] else TimerEnv(world.enqueued[0])

  // The world without the mailbox's front. A front in `held` leaves it from its head:
  // the stash is empty unless the actor stashes (`stashEmptyUnlessStashing`), and while
  // it stashes a put-back envelope is stashed again, as only unwrapped payloads are put
  // back (`stashedTimerNotWrapped`); `deliverableWhileStashing` covers the broken mode.
  pure def withoutFront(world: World): World =
    if (frontIsHeld(world)) { ...world, held: tailOf(world.held) }
    else { ...world, enqueued: tailOf(world.enqueued) }

  // The world with the mailbox's front moved to the back of the stash as `env`.
  pure def stashingFront(world: World, env: Envelope): World =
    if (frontIsHeld(world)) { ...world, held: world.held.replaceAt(world.stashed, env), stashed: world.stashed + 1 }
    else { ...world, held: world.held.append(env), stashed: world.stashed + 1, enqueued: tailOf(world.enqueued) }

  // Only BugStashWrappedTimer stashes timer envelopes. The model does not take one
  // that unstashAll put back out of the middle of `held`, between the stash and the
  // envelopes behind it, while the actor stashes again: the broken modes do not take
  // this step. Keeping it would need a fold to remove an element from the middle of a
  // list: 10 steps took Apalache 76.6 s with it and 38.7 s without. In "Fixed" the step
  // never comes up (`deliverableWhileStashingHolds`), and the negative controls and
  // the fixture's mutants never took it before this shape (#1678).
  pure def deliverableWhileStashing(world: World): bool =
    not(frontIsHeld(world) and world.stashed > 0 and match frontOf(world) {
      | TimerEnv(_) => true
      | PlainEnv(_) => false
    })

  // Actor.scala:161-164 (`NotInfluenceReceiveTimeout`).
  pure def influencesTimeout(payload: Payload): bool = payload != TickWithoutTimeout

  // ActorCell.scala:568-584, ReceiveTimeout.scala:49-67, 88-92. With a finite deadline
  // already scheduled and no setting change, invoke uses the incoming wrapper both
  // before and after aroundReceive. Count rearms caused by timer envelopes, even if
  // interception drops their payload. Other messages and deadline expiry are outside
  // this counter; receive_timeout.qnt models the timeout state machine.
  pure def onTimerInvoke(world: World, envelope: TimerEnvelope): World = {
    ...world,
    timerDeadlineRearms: world.timerDeadlineRearms + (if (envelope.influencesTimeout) 1 else 0),
  }

  action init: bool = {
    w' = INITIAL_WORLD
  }

  // TimerSchedulerImpl.scala:82-109 (`startSingleTimer` / `startTimerWithFixedDelay` / `startTimerAtFixedRate`)
  action startTimer(key: TimerKey, payload: Payload, repeat: bool): bool = all {
    w.alive,
    val nextGen = w.timerGen + 1
    val entry = { active: true, payload: payload, task: if (repeat) Repeating else OncePending, gen: nextGen }
    w' = {
      ...w,
      timerGen: nextGen,
      timers: w.timers.set(key, entry),
    }
  }

  action startSingle(key: TimerKey, payload: Payload): bool =
    startTimer(key, payload, false)

  action startRepeating(key: TimerKey, payload: Payload): bool =
    startTimer(key, payload, true)

  // TimerSchedulerImpl.scala:92-105: scheduleOnce sends a single wrapper bearing its
  // payload's timeout classification. After sending, the timer is still registered until
  // interceptTimerMsg removes it (lines 144-148). Replacing the key starts a new task.
  action fireTimerIn(mode: Mode, key: TimerKey): bool = all {
    w.alive,
    isActive(w.timers, key),
    mailboxLength(w) < MAX_MAILBOX,
    val entry = w.timers.get(key)
    val expected = influencesTimeout(entry.payload)
    val marker = expected or mode == "BugLoseTimeoutMarker"
    val envelope = { key: key, gen: entry.gen, owner: w.owner, influencesTimeout: marker }
    all {
      entry.task != OnceEnqueued or mode == "BugRefireSingleTask",
      w' = {
        ...w,
        timers: if (entry.task == OncePending) w.timers.set(key, { ...entry, task: OnceEnqueued }) else w.timers,
        enqueued: w.enqueued.append(envelope),
        singleRefired: w.singleRefired or entry.task == OnceEnqueued,
        timeoutMarkerLost: w.timeoutMarkerLost or marker != expected,
      }
    }
  }

  action fireTimer(key: TimerKey): bool = fireTimerIn(MODE, key)

  // TimerSchedulerImpl.scala:114-124 (`cancel`)
  action cancelTimer(key: TimerKey): bool = all {
    w.alive,
    w' = {
      ...w,
      timers: removeKey(w.timers, key),
    }
  }

  // Timers.scala:51-67 + TimerSchedulerImpl.scala:133-159 (`aroundReceive` + `interceptTimerMsg`)
  action deliverNextIn(mode: Mode): bool = all {
    w.alive,
    mailboxLength(w) > 0,
    deliverableWhileStashing(w),
    val rest = withoutFront(w)
    // Assign once so Apalache checks these delivery outcomes in one transition.
    w' = match frontOf(w) {
      | PlainEnv(p) =>
          if (w.stashing) {
            stashingFront(w, PlainEnv(p))
          } else {
            ...rest,
            deliveredCount: w.deliveredCount + 1,
            lastDelivered: p,
          }
      | TimerEnv(tm) =>
          val incoming = onTimerInvoke(rest, tm)
          if (not(isActive(w.timers, tm.key))) {
            // TimerSchedulerImpl.scala:135-138: removed/canceled timer
            ...incoming,
            discarded: w.discarded + 1,
          } else {
            val t = w.timers.get(tm.key)
            val ownerMismatch = tm.owner != w.owner
            val genMismatch = tm.gen != t.gen
            val rejectOwner = ownerMismatch and mode != "BugIgnoreOwner"
            val rejectGen = genMismatch and mode != "BugIgnoreGen"
            if (rejectOwner or rejectGen) {
              // TimerSchedulerImpl.scala:140-143, 149-156
              ...incoming,
              discarded: w.discarded + 1,
            } else {
              // Accepted (possibly erroneously under "BugIgnoreOwner" / "BugIgnoreGen")
              val isStale = ownerMismatch or genMismatch
              val removeAfter = t.task != Repeating and mode != "BugKeepSingleActive"
              val singleKept = t.task != Repeating and not(removeAfter)
              val nextTimers = if (removeAfter) removeKey(w.timers, tm.key) else w.timers
              match t.payload {
                | PoisonPill =>
                    // Timers.scala:55-56 (`AutoReceivedMessage` -> `autoReceiveMessage` -> `aroundPostStop`)
                    val timersAtPostStop = if (mode == "BugSkipCancelOnStop") nextTimers else NO_TIMERS
                    {
                      ...incoming,
                      alive: false,
                      timers: timersAtPostStop,
                      postStops: w.postStops + 1,
                      lastPostStop: { timerActive: anyActive(timersAtPostStop) },
                      autoStopped: true,
                      staleAccepted: w.staleAccepted or isStale,
                      singleKeptActive: w.singleKeptActive or singleKept,
                    }
                | _ =>
                    if (w.stashing) {
                      // Timers.scala:60: currentMessage updated to unwrapped payload before stash()
                      val stashedEnv = if (mode == "BugStashWrappedTimer") TimerEnv(tm) else PlainEnv(t.payload)
                      {
                        ...onTimerInvoke(stashingFront(w, stashedEnv), tm),
                        timers: nextTimers,
                        staleAccepted: w.staleAccepted or isStale,
                        singleKeptActive: w.singleKeptActive or singleKept,
                      }
                    } else {
                      ...incoming,
                      timers: nextTimers,
                      deliveredCount: w.deliveredCount + 1,
                      lastDelivered: t.payload,
                      staleAccepted: w.staleAccepted or isStale,
                      singleKeptActive: w.singleKeptActive or singleKept,
                    }
              }
            }
          }
    }
  }

  action deliverNext: bool = deliverNextIn(MODE)

  // Timers.scala:41-44, 57-61 + TimerSpec.scala:326-360:
  // Accepting an ordinary timer message whose receive throws triggers aroundPreRestart
  // with `currentMessage` already unwrapped to the payload and all timers cancelled.
  // Stash.scala:88-90: a stashing actor's preRestart calls unstashAll(), which puts the
  // stashed envelopes back at the front of the mailbox.
  action deliverTimerAndFailIn(mode: Mode): bool = all {
    w.alive,
    mailboxLength(w) > 0,
    deliverableWhileStashing(w),
    match frontOf(w) {
      | TimerEnv(tm) =>
          all {
            isActive(w.timers, tm.key),
            val t = w.timers.get(tm.key)
            all {
              tm.owner == w.owner,
              tm.gen == t.gen,
              t.payload != PoisonPill,
              // TimerSchedulerImpl.scala:146-147: a single timer is removed when its message
              // is accepted, before receive throws.
              val afterAccept = if (t.task != Repeating and mode != "BugKeepSingleActive") removeKey(w.timers, tm.key) else w.timers
              val timersAfterCancel = if (mode == "BugSkipCancelOnRestart") afterAccept else NO_TIMERS
              val unwrappedOk = mode != "BugPassWrappedOnFail"
              val incoming = onTimerInvoke(withoutFront(w), tm)
              w' = {
                ...incoming,
                owner: w.owner + 1,
                timerGen: 0,
                timers: NO_TIMERS,
                stashed: 0,
                stashing: false,
                preRestarts: w.preRestarts + 1,
                lastPreRestart: {
                  timerActive: anyActive(timersAfterCancel),
                  unwrapped: unwrappedOk,
                },
              }
            }
          }
      | PlainEnv(_) => all {
          false,
          w' = w,
        }
    }
  }

  action deliverTimerAndFail: bool = deliverTimerAndFailIn(MODE)

  // Timers.scala:41-44 + TimerSpec.scala:251-300:
  // Restart triggered by an ordinary exception cancels all timers before preRestart and
  // creates a fresh incarnation (`owner + 1`, `timerGen = 0`, empty timers), while any
  // already-enqueued TimerEnvs remain in the mailbox to be filtered by `owner`.
  // Stash.scala:88-90: preRestart unstashes first, so stashed envelopes go back to the
  // front of the mailbox: the stash already sits in front of it in `held`.
  action triggerRestartIn(mode: Mode): bool = all {
    w.alive,
    val timersAfterCancel = if (mode == "BugSkipCancelOnRestart") w.timers else NO_TIMERS
    w' = {
      ...w,
      owner: w.owner + 1,
      timerGen: 0,
      timers: NO_TIMERS,
      stashed: 0,
      stashing: false,
      preRestarts: w.preRestarts + 1,
      lastPreRestart: {
        timerActive: anyActive(timersAfterCancel),
        unwrapped: true,
      },
    }
  }

  action triggerRestart: bool = triggerRestartIn(MODE)

  // Timers.scala:46-49 + TimerSpec.scala:302-307 (`aroundPostStop` cancels all timers)
  action stopActorIn(mode: Mode): bool = all {
    w.alive,
    val timersAtPostStop = if (mode == "BugSkipCancelOnStop") w.timers else NO_TIMERS
    w' = {
      ...w,
      alive: false,
      timers: timersAtPostStop,
      postStops: w.postStops + 1,
      lastPostStop: { timerActive: anyActive(timersAtPostStop) },
    }
  }

  action stopActor: bool = stopActorIn(MODE)

  // TimerSpec.scala:368-450 (`TimersAndStashSpec`)
  action enterStashing: bool = all {
    w.alive,
    not(w.stashing),
    w' = {
      ...w,
      stashing: true,
    }
  }

  // Stash.scala:88-102 + TimerSpec.scala:376-378:
  // `unstashAll()` prepends stashed envelopes in FIFO order ahead of the current mailbox.
  // The stash already sits in front of the mailbox in `held`, so it only stops being the stash.
  action stopStashingAndUnstashAll: bool = all {
    w.alive,
    w.stashing,
    w' = {
      ...w,
      stashing: false,
      stashed: 0,
    }
  }

  action step: bool = any {
    nondet k = oneOf(KEYS)
    nondet p = oneOf(Set(Tick(1), Tick(2), TickWithoutTimeout, Scheduled, PoisonPill))
    startSingle(k, p),
    nondet k = oneOf(KEYS)
    nondet p = oneOf(Set(Tick(1), Tick(2)))
    startRepeating(k, p),
    nondet k = oneOf(KEYS)
    fireTimer(k),
    nondet k = oneOf(KEYS)
    cancelTimer(k),
    deliverNext,
    deliverTimerAndFail,
    triggerRestart,
    stopActor,
    enterStashing,
    stopStashingAndUnstashAll,
  }

  // --- Invariants ---

  // Timers.scala:42: preRestart never observes active timers.
  val noActiveTimersInPreRestart: bool =
    w.preRestarts > 0 implies not(w.lastPreRestart.timerActive)

  // Timers.scala:60: preRestart receives unwrapped timer message, never wrapped TimerMsg.
  val preRestartReceivesUnwrappedMessage: bool =
    w.preRestarts > 0 implies w.lastPreRestart.unwrapped

  // Timers.scala:47: postStop never observes active timers.
  val noActiveTimersInPostStop: bool =
    w.postStops > 0 implies not(w.lastPostStop.timerActive)

  // Timers.scala:47: a stopped actor retains no active timers.
  val stoppedActorHasNoTimers: bool =
    not(w.alive) implies not(anyActive(w.timers))

  // TimerSchedulerImpl.scala:134-158: stale owner/generation timers are never accepted.
  val noStaleDelivery: bool =
    not(w.staleAccepted)

  // TimerSchedulerImpl.scala:146-147: non-repeating timers are removed upon delivery.
  val singleTimerRemovedOnDelivery: bool =
    not(w.singleKeptActive)

  val singleTaskEnqueuedAtMostOnce: bool = not(w.singleRefired)

  val timerEnvelopePreservesTimeoutMarker: bool = not(w.timeoutMarkerLost)

  // Timers.scala:60: stashed timer messages are unwrapped PlainEnv, never raw TimerEnv,
  // in the stash and after unstashAll puts them back.
  val stashedTimerNotWrapped: bool =
    w.held.indices().forall(i => match w.held[i] {
      | PlainEnv(_) => true
      | TimerEnv(_) => false
    })

  // Stash.scala:88-102: the stash holds envelopes only while the actor stashes; unstashAll
  // and a restart empty it. `withoutFront` takes a front in `held` from its head on this.
  val stashEmptyUnlessStashing: bool = w.stashing or w.stashed == 0

  // `deliverableWhileStashing` never holds back a step that could take the mailbox's front.
  val deliverableWhileStashingHolds: bool =
    (w.alive and mailboxLength(w) > 0) implies deliverableWhileStashing(w)

  // Timers.scala:55-56: AutoReceivedMessage (PoisonPill) is handled by autoReceiveMessage,
  // never delivered to user receive.
  val poisonPillNeverDeliveredToUserReceive: bool =
    w.deliveredCount > 0 implies w.lastDelivered != PoisonPill

  val invariant: bool = all {
    noActiveTimersInPreRestart,
    preRestartReceivesUnwrappedMessage,
    noActiveTimersInPostStop,
    stoppedActorHasNoTimers,
    noStaleDelivery,
    singleTimerRemovedOnDelivery,
    singleTaskEnqueuedAtMostOnce,
    timerEnvelopePreservesTimeoutMarker,
    stashedTimerNotWrapped,
    stashEmptyUnlessStashing,
    deliverableWhileStashingHolds,
    poisonPillNeverDeliveredToUserReceive,
  }

  // --- Positive witness runs (covering all 13 TimerSpec cases & every action) ---

  // TimerSpec.scala:201 ("schedule non-repeated ticks")
  run singleTimerFiresOnceAndStopsTest =
    init
      .then(startSingle("T", Tick(1)))
      .then(fireTimer("T"))
      .then(deliverNext)
      .then(stopActor)
      .expect(invariant and w.deliveredCount == 1 and w.lastDelivered == Tick(1) and not(w.alive) and w.postStops == 1 and not(w.lastPostStop.timerActive))

  // Timers.scala:338-347: a single task may only enqueue once per registration.
  run singleTaskCannotFireAgainWhileQueuedTest =
    init
      .then(startSingle("T", Tick(1)))
      .then(fireTimer("T"))
      .then(fireTimer("T"))
      .fail()

  run singleTaskCanFireAfterReplacingQueuedGenerationTest =
    init
      .then(startSingle("T", Tick(1)))
      .then(fireTimer("T"))
      .expect(w.timers.get("T").task == OnceEnqueued and mailboxLength(w) == 1)
      .then(startSingle("T", Tick(2)))
      .then(fireTimer("T"))
      .expect(w.timers.get("T").task == OnceEnqueued and mailboxLength(w) == 2)
      .then(deliverNext)
      .then(deliverNext)
      .expect(invariant and w.discarded == 1 and w.deliveredCount == 1 and w.lastDelivered == Tick(2))

  // ActorContext.setReceiveTimeout (ActorCell.scala:85-98) exempts marked messages.
  run nonInfluencingTimerKeepsDeadlineTest =
    init
      .then(startSingle("T", TickWithoutTimeout))
      .then(fireTimer("T"))
      .expect(invariant and w.timerDeadlineRearms == 0)
      .then(deliverNext)
      .expect(invariant and w.timerDeadlineRearms == 0 and w.deliveredCount == 1 and w.lastDelivered == TickWithoutTimeout)

  run influencingTimerRearmsDeadlineTest =
    init
      .then(startSingle("T", Tick(1)))
      .then(fireTimer("T"))
      .expect(invariant and w.timerDeadlineRearms == 0)
      .then(deliverNext)
      .expect(invariant and w.timerDeadlineRearms == 1 and w.deliveredCount == 1 and w.lastDelivered == Tick(1))

  run discardedNonInfluencingTimerKeepsDeadlineTest =
    init
      .then(startSingle("T", TickWithoutTimeout))
      .then(fireTimer("T"))
      .then(cancelTimer("T"))
      .then(deliverNext)
      .expect(invariant and w.discarded == 1 and w.deliveredCount == 0 and w.timerDeadlineRearms == 0)

  run discardedInfluencingTimerRearmsDeadlineTest =
    init
      .then(startSingle("T", Tick(1)))
      .then(fireTimer("T"))
      .then(cancelTimer("T"))
      .then(deliverNext)
      .expect(invariant and w.discarded == 1 and w.deliveredCount == 0 and w.timerDeadlineRearms == 1)

  // TimerSpec.scala:212 ("schedule repeated ticks")
  run repeatingTimerFiresMultipleTimesTest =
    init
      .then(startRepeating("T", Tick(1)))
      .then(fireTimer("T"))
      .then(deliverNext)
      .expect(w.deliveredCount == 1 and w.lastDelivered == Tick(1))
      .then(fireTimer("T"))
      .then(deliverNext)
      .then(stopActor)
      .expect(invariant and w.deliveredCount == 2 and w.lastDelivered == Tick(1) and w.postStops == 1 and not(w.lastPostStop.timerActive))

  run repeatingTaskCanFireAgainWhileQueuedTest =
    init
      .then(startRepeating("T", Tick(1)))
      .then(fireTimer("T"))
      .then(fireTimer("T"))
      .expect(invariant and mailboxLength(w) == 2 and w.timers.get("T").task == Repeating)
      .then(deliverNext)
      .expect(w.deliveredCount == 1 and w.lastDelivered == Tick(1))
      .then(deliverNext)
      .expect(invariant and w.deliveredCount == 2 and w.lastDelivered == Tick(1) and w.timers.get("T").task == Repeating)

  // TimerSpec.scala:225 ("replace timer")
  run replaceTimerDiscardsEnqueuedOldGenTest =
    init
      .then(startRepeating("T", Tick(1)))
      .then(fireTimer("T"))
      .then(startRepeating("T", Tick(2)))
      .then(fireTimer("T"))
      .then(deliverNext)
      .then(deliverNext)
      .then(stopActor)
      .expect(invariant and w.discarded == 1 and w.deliveredCount == 1 and w.lastDelivered == Tick(2))

  // TimerSpec.scala:240 ("cancel timer")
  run cancelTimerDiscardsEnqueuedTimerTest =
    init
      .then(startRepeating("T", Tick(1)))
      .then(fireTimer("T"))
      .then(cancelTimer("T"))
      .then(deliverNext)
      .then(stopActor)
      .expect(invariant and w.discarded == 1 and w.deliveredCount == 0)

  // TimerSpec.scala:251 ("cancel timers when restarted")
  run restartCancelsActiveTimersTest =
    init
      .then(startRepeating("T", Tick(1)))
      .then(triggerRestart)
      .then(stopActor)
      .expect(invariant and w.preRestarts == 1 and w.lastPreRestart == { timerActive: false, unwrapped: true } and w.postStops == 1 and not(w.lastPostStop.timerActive))

  // TimerSpec.scala:261 ("discard timers from old incarnation after restart, alt 1")
  // Old incarnation enqueues ("T", gen=1, owner=1); after restart, new incarnation starts
  // ("T", gen=1, owner=2). Same key & same gen, distinguished only by owner!
  run restartDiscardsOldIncarnationSameKeySameGenAlt1Test =
    init
      .then(startRepeating("T", Tick(1)))
      .then(fireTimer("T"))
      .then(triggerRestart)
      .then(startRepeating("T", Tick(2)))
      .then(fireTimer("T"))
      .then(deliverNext)
      .then(deliverNext)
      .then(stopActor)
      .expect(invariant and w.discarded == 1 and w.deliveredCount == 1 and w.lastDelivered == Tick(2))

  // TimerSpec.scala:281 ("discard timers from old incarnation after restart, alt 2")
  run restartDiscardsOldIncarnationAfterBumpAlt2Test =
    init
      .then(startRepeating("T", Tick(1)))
      .then(startRepeating("T", Tick(2)))
      .then(fireTimer("T"))
      .then(triggerRestart)
      .then(startRepeating("T", Tick(1)))
      .then(fireTimer("T"))
      .then(deliverNext)
      .then(deliverNext)
      .then(stopActor)
      .expect(invariant and w.discarded == 1 and w.deliveredCount == 1 and w.lastDelivered == Tick(1))

  // TimerSpec.scala:302 ("cancel timers when stopped")
  run stopCancelsActiveTimersTest =
    init
      .then(startRepeating("T", Tick(1)))
      .then(stopActor)
      .expect(invariant and not(w.alive) and w.postStops == 1 and not(w.lastPostStop.timerActive))

  // TimerSpec.scala:309 ("handle AutoReceivedMessages automatically")
  run autoReceivedPoisonPillStopsActorTest =
    init
      .then(startSingle("A", PoisonPill))
      .then(fireTimer("A"))
      .then(deliverNext)
      .expect(invariant and not(w.alive) and w.autoStopped and w.deliveredCount == 0)

  // TimerSpec.scala:350 ("pass the unwrapped timer message to preRestart for non-stash actors")
  run supervisionPassesUnwrappedTimerMsgToPreRestartTest =
    init
      .then(startSingle("T", Scheduled))
      .then(fireTimer("T"))
      .then(deliverTimerAndFail)
      .then(stopActor)
      .expect(invariant and w.preRestarts == 1 and w.lastPreRestart == { timerActive: false, unwrapped: true })

  // TimerSpec.scala:425, 433, 441 ("Timers combined with stashing")
  run stashUnstashesUnwrappedTimerMessageTest =
    init
      .then(enterStashing)
      .then(startSingle("T", Scheduled))
      .then(fireTimer("T"))
      .then(deliverNext)
      .then(stopStashingAndUnstashAll)
      .then(deliverNext)
      .then(stopActor)
      .expect(invariant and w.deliveredCount == 1 and w.lastDelivered == Scheduled and w.discarded == 0)

  // Stash.scala:88-90: a restart of a stashing actor puts the stashed (unwrapped) timer
  // message back at the front of the mailbox, so the new incarnation receives it.
  run restartUnstashesStashedTimerMessageTest =
    init
      .then(enterStashing)
      .then(startSingle("T", Scheduled))
      .then(fireTimer("T"))
      .then(deliverNext)
      .then(triggerRestart)
      .then(deliverNext)
      .then(stopActor)
      .expect(invariant and w.deliveredCount == 1 and w.lastDelivered == Scheduled and w.preRestarts == 1 and w.lastPreRestart == { timerActive: false, unwrapped: true })

  // --- Negative controls (broken modes must violate `invariant`) ---

  run bugIgnoreOwnerViolatesInvariantTest =
    init
      .then(startRepeating("T", Tick(1)))
      .then(fireTimerIn("BugIgnoreOwner", "T"))
      .then(triggerRestartIn("BugIgnoreOwner"))
      .then(startRepeating("T", Tick(2)))
      .then(deliverNextIn("BugIgnoreOwner"))
      .expect(not(invariant) and not(noStaleDelivery))

  run bugIgnoreGenViolatesInvariantTest =
    init
      .then(startRepeating("T", Tick(1)))
      .then(fireTimerIn("BugIgnoreGen", "T"))
      .then(startRepeating("T", Tick(2)))
      .then(deliverNextIn("BugIgnoreGen"))
      .expect(not(invariant) and not(noStaleDelivery))

  run bugKeepSingleActiveViolatesInvariantTest =
    init
      .then(startSingle("T", Tick(1)))
      .then(fireTimerIn("BugKeepSingleActive", "T"))
      .then(deliverNextIn("BugKeepSingleActive"))
      .expect(not(invariant) and not(singleTimerRemovedOnDelivery))

  run bugSkipCancelOnRestartViolatesInvariantTest =
    init
      .then(startRepeating("T", Tick(1)))
      .then(triggerRestartIn("BugSkipCancelOnRestart"))
      .expect(not(invariant) and not(noActiveTimersInPreRestart))

  run bugSkipCancelOnStopViolatesInvariantTest =
    init
      .then(startRepeating("T", Tick(1)))
      .then(stopActorIn("BugSkipCancelOnStop"))
      .expect(not(invariant) and not(noActiveTimersInPostStop) and not(stoppedActorHasNoTimers))

  run bugPassWrappedOnFailViolatesInvariantTest =
    init
      .then(startSingle("T", Scheduled))
      .then(fireTimerIn("BugPassWrappedOnFail", "T"))
      .then(deliverTimerAndFailIn("BugPassWrappedOnFail"))
      .expect(not(invariant) and not(preRestartReceivesUnwrappedMessage))

  run bugStashWrappedTimerViolatesInvariantTest =
    init
      .then(enterStashing)
      .then(startSingle("T", Scheduled))
      .then(fireTimerIn("BugStashWrappedTimer", "T"))
      .then(deliverNextIn("BugStashWrappedTimer"))
      .expect(not(invariant) and not(stashedTimerNotWrapped))

  run bugRefireSingleTaskViolatesInvariantTest =
    init
      .then(startSingle("T", Tick(1)))
      .then(fireTimerIn("BugRefireSingleTask", "T"))
      .expect(invariant)
      .then(fireTimerIn("BugRefireSingleTask", "T"))
      .expect(not(singleTaskEnqueuedAtMostOnce) and mailboxLength(w) == 2)

  run bugLoseTimeoutMarkerViolatesInvariantTest =
    init
      .then(startSingle("T", TickWithoutTimeout))
      .then(fireTimerIn("BugLoseTimeoutMarker", "T"))
      .expect(not(timerEnvelopePreservesTimeoutMarker))
      .then(deliverNextIn("BugLoseTimeoutMarker"))
      .expect(w.timerDeadlineRearms == 1 and w.deliveredCount == 1 and w.lastDelivered == TickWithoutTimeout)
}
