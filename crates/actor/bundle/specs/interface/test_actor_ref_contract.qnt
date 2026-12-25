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

// The shared handle that a `TestActorRef` reads one actor through
// (design docs/design/issue-182-test-actor-ref.md, sections 3 and 6).
//
// One actor is modelled: its lifecycle (pending, running, stopped), the
// generation of its instance, the abstract state of the current
// instance, and its mailbox. The mailbox holds user messages and
// probes. A probe is the numbered control message that a read of the
// underlying actor sends, as Pekko's `underlyingActor` asks with
// `InternalGetActor`; processing it records the processed number and
// takes the snapshot of the instance that processes it. A read is split
// in two: `startRead` sends the probe, and `finishRead` returns once the
// probe has been processed or the actor has stopped. While a read is
// ready to finish nothing else runs, because the reader checks after
// every step it drives.
//
// `directReceive` is `TestActorRef.receive`: the behaviour runs at once,
// outside the mailbox. On the default calling-thread dispatcher (`ctd`), a
// self-stop queued inside `receive` runs synchronously before `receive`
// returns (`CallingThreadDispatcher.scala:223-230`), and `init` starts the
// actor immediately (`phase == "running"`). When a recipe explicitly names a
// hand-driven dispatcher (`ctd == false`, `TestActorRef.scala:58-78`), queued
// messages and self-stops wait for the mailbox's own run (#259, #1972).
//
// A receive timeout of `timeout` ticks, which `pre_start` sets, is due one
// period after the last message that influences it (Pekko's
// `dungeon/ReceiveTimeout.scala`); `tick` advances the clock and delivers the
// `ReceiveTimeout` that is due, which influences the next one. A probe sent
// once the actor has started leaves the deadline where it was, as Pekko's
// `underlyingActor` reads an initialized actor directly; a probe sent before
// the start moves it, as Pekko's `InternalGetActor` does (#515).
//
// The end of the actor is also read by callers other than the test (#384):
// from inside another actor's `receive`, and from another thread while that
// `receive` drives the system. Pekko reads `isTerminated` from the mailbox
// without a lock (`dungeon/Dispatch.scala`), so the check answers every
// caller. A probe read of a running actor from another thread is refused
// until stage 5 (#256).
//
// Message contents, the choice of the supervisor's directive, and other
// actors are not modelled: a restart or a stop happens whenever the step
// says so.
module test_actor_ref {
  // `rearms`: the probe was sent before the start and moves the deadline.
  type Item = { probe: bool, seq: int, before: int, rearms: bool }

  pure val MaxSeq = 4
  pure val MaxUser = 4
  pure val MaxQueue = 3
  pure val MaxClock = 4
  pure val Period = 2
  pure val Callers = Set("test", "inside", "other")

  // Fixed for a run: whether the actor runs on the default calling-thread
  // dispatcher (`true`) or an explicitly named hand-driven dispatcher (`false`).
  var ctd: bool
  // The actor.
  var phase: str
  var generation: int
  var instState: int
  var mailbox: List[Item]
  var stopPending: bool
  // The handle, which outlives a restart.
  var processedSeq: int
  var lastSeq: int
  var snapState: int
  var snapGen: int
  var terminated: bool
  // Watchers learn of the stop through `Terminated`.
  var notified: bool
  // The reader.
  var reading: bool
  var target: int
  // Model-only bookkeeping.
  var userSent: int
  var userDone: int
  var rewound: bool
  var staleRead: bool
  var probeLeak: bool
  var overtaken: bool
  var directStopUnsettled: bool
  // The receive timeout: the clock, the period (0 when none is set), when
  // the next `ReceiveTimeout` is due, the last tick that influenced it, and
  // how many were delivered.
  var clock: int
  var timeout: int
  var deadline: int
  var influencedAt: int
  var timeouts: int
  // What the last read of a caller answered: "none", "live", "terminated",
  // or "refused".
  var answer: str
  var checkRefused: bool

  action initWith(onCtd: bool, period: int): bool = all {
    ctd' = onCtd,
    clock' = 0,
    timeout' = period,
    deadline' = if (onCtd) period else 0,
    influencedAt' = 0,
    timeouts' = 0,
    answer' = "none",
    checkRefused' = false,
    phase' = if (onCtd) "running" else "pending",
    generation' = 0,
    instState' = 0,
    mailbox' = List(),
    stopPending' = false,
    processedSeq' = 0,
    lastSeq' = 0,
    snapState' = 0,
    snapGen' = 0,
    terminated' = false,
    notified' = false,
    reading' = false,
    target' = 0,
    userSent' = 0,
    userDone' = 0,
    rewound' = false,
    staleRead' = false,
    probeLeak' = false,
    overtaken' = false,
    directStopUnsettled' = false,
  }

  action init = {
    nondet onCtd = Set(true, false).oneOf()
    nondet period = Set(0, Period).oneOf()
    initWith(onCtd, period)
  }

  pure def hasProbe(queue: List[Item]): bool =
    queue.indices().exists(i => queue[i].probe)

  pure def removeAt(queue: List[Item], at: int): List[Item] =
    range(0, MaxQueue + 2).foldl(List(), (acc, j) => if (j < queue.length() and j != at) acc.append(queue[j]) else acc)

  val readReady = reading and (processedSeq >= target or terminated)

  action keepHandle = all {
    processedSeq' = processedSeq,
    lastSeq' = lastSeq,
    snapState' = snapState,
    snapGen' = snapGen,
    terminated' = terminated,
  }

  action keepReader = all {
    reading' = reading,
    target' = target,
  }

  action keepGhosts = all {
    rewound' = rewound,
    staleRead' = staleRead,
    probeLeak' = probeLeak,
    overtaken' = overtaken,
    directStopUnsettled' = directStopUnsettled,
  }

  action keepActor = all {
    ctd' = ctd,
    phase' = phase,
    generation' = generation,
    instState' = instState,
    mailbox' = mailbox,
    stopPending' = stopPending,
  }

  action keepTime = all {
    clock' = clock,
    timeout' = timeout,
    deadline' = deadline,
    influencedAt' = influencedAt,
    timeouts' = timeouts,
  }

  action keepCaller = all {
    answer' = answer,
    checkRefused' = checkRefused,
  }

  // The message that influences the receive timeout is handled now.
  action rearm = all {
    clock' = clock,
    timeout' = timeout,
    deadline' = if (timeout > 0) clock + timeout else deadline,
    influencedAt' = clock,
    timeouts' = timeouts,
  }

  // The actor's `pre_start` runs in its own run after the creation returned.
  action start = all {
    phase == "pending",
    ctd' = ctd,
    phase' = "running",
    generation' = generation,
    instState' = 0,
    mailbox' = mailbox,
    stopPending' = stopPending,
    keepHandle,
    keepReader,
    keepGhosts,
    notified' = notified,
    userSent' = userSent,
    userDone' = userDone,
    rearm,
    keepCaller,
  }

  // The stop is final: the handle is marked before any watcher is told,
  // and the probes still queued are dropped without a dead letter.
  action finishStop(dropProbes: bool, markHandle: bool): bool = all {
    ctd' = ctd,
    phase' = "stopped",
    generation' = generation,
    instState' = instState,
    mailbox' = List(),
    stopPending' = false,
    processedSeq' = processedSeq,
    lastSeq' = lastSeq,
    snapState' = snapState,
    snapGen' = snapGen,
    terminated' = markHandle,
    notified' = notified,
    keepReader,
    rewound' = rewound,
    staleRead' = staleRead,
    probeLeak' = (probeLeak or (not(dropProbes) and hasProbe(mailbox))),
    overtaken' = overtaken,
    directStopUnsettled' = directStopUnsettled,
    userSent' = userSent,
    userDone' = userDone,
    keepTime,
    keepCaller,
  }

  // A start that fails stops the actor (the supervisor's decision).
  action startFails = all {
    phase == "pending",
    finishStop(true, true),
  }

  action sendUser = all {
    phase != "stopped",
    ctd implies not(stopPending),
    userSent < MaxUser,
    (not(ctd)) implies mailbox.length() < MaxQueue,
    ctd' = ctd,
    phase' = phase,
    generation' = generation,
    stopPending' = stopPending,
    userSent' = userSent + 1,
    if (ctd) all {
      mailbox' = mailbox,
      instState' = instState + 1,
      userDone' = userDone + 1,
      rearm,
    } else all {
      mailbox' = mailbox.append({ probe: false, seq: 0, before: 0, rearms: false }),
      instState' = instState,
      userDone' = userDone,
      keepTime,
    },
    keepHandle,
    keepReader,
    keepGhosts,
    notified' = notified,
    keepCaller,
  }

  // A read sends a new probe behind every message already queued. On
  // CallingThread (`ctd`), the probe runs synchronously when the actor is
  // running. A read of a stopped actor sends nothing and finishes by panicking.
  action startReadWith(readsRearm: bool): bool = all {
    not(reading),
    ctd implies not(stopPending),
    lastSeq < MaxSeq,
    (not(ctd)) implies mailbox.length() < MaxQueue,
    val seq = lastSeq + 1
    val syncProbe = ctd and phase == "running"
    all {
      ctd' = ctd,
      reading' = true,
      target' = seq,
      lastSeq' = seq,
      mailbox' = if (phase == "stopped" or syncProbe) mailbox
        else mailbox.append({ probe: true, seq: seq, before: userSent, rearms: phase == "pending" }),
      processedSeq' = if (syncProbe) seq else processedSeq,
      snapState' = if (syncProbe) instState else snapState,
      snapGen' = if (syncProbe) generation else snapGen,
      clock' = clock,
      timeout' = timeout,
      deadline' = if (syncProbe and readsRearm and timeout > 0) clock + timeout else deadline,
      influencedAt' = influencedAt,
      timeouts' = timeouts,
    },
    phase' = phase,
    generation' = generation,
    instState' = instState,
    stopPending' = stopPending,
    terminated' = terminated,
    keepGhosts,
    notified' = notified,
    userSent' = userSent,
    userDone' = userDone,
    keepCaller,
  }

  action startRead = startReadWith(false)

  // The mailbox hands the item at `at` to the running actor. A probe is
  // taken by the executor before the behaviour, so a changed behaviour
  // or a stash cannot hold it back. A user message moves the receive
  // timeout, and so does a probe sent before the start. With
  // `readsRearm`, every probe moves it, as before #515.
  action deliverAtWith(at: int, readsRearm: bool): bool = all {
    phase == "running",
    not(stopPending),
    mailbox.length() > at,
    val got = mailbox[at]
    all {
      mailbox' = removeAt(mailbox, at),
      instState' = if (got.probe) instState else instState + 1,
      userDone' = if (got.probe) userDone else userDone + 1,
      processedSeq' = if (got.probe) got.seq else processedSeq,
      snapState' = if (got.probe) instState else snapState,
      snapGen' = if (got.probe) generation else snapGen,
      rewound' = (rewound or (got.probe and got.seq < processedSeq)),
      overtaken' = (overtaken or (got.probe and userDone < got.before)),
      if (not(got.probe) or got.rearms) rearm
      else all {
        clock' = clock,
        timeout' = timeout,
        deadline' = if (readsRearm and timeout > 0) clock + timeout else deadline,
        influencedAt' = influencedAt,
        timeouts' = timeouts,
      },
    },
    ctd' = ctd,
    phase' = phase,
    generation' = generation,
    stopPending' = stopPending,
    lastSeq' = lastSeq,
    terminated' = terminated,
    keepReader,
    staleRead' = staleRead,
    probeLeak' = probeLeak,
    directStopUnsettled' = directStopUnsettled,
    notified' = notified,
    userSent' = userSent,
    keepCaller,
  }

  action deliverAt(at: int): bool = deliverAtWith(at, false)

  action deliverHead = deliverAt(0)

  // `context.stop`, `PoisonPill`, or a stop from outside: the system queue
  // takes it before any user message.
  action requestStop = all {
    phase != "stopped",
    not(stopPending),
    ctd' = ctd,
    stopPending' = true,
    phase' = phase,
    generation' = generation,
    instState' = instState,
    mailbox' = mailbox,
    keepHandle,
    keepReader,
    keepGhosts,
    notified' = notified,
    userSent' = userSent,
    userDone' = userDone,
    keepTime,
    keepCaller,
  }

  action processStop = all {
    stopPending,
    phase != "stopped",
    finishStop(true, true),
  }

  // A restart builds a new instance; the handle keeps its numbers.
  action restartWith(nextProcessed: int): bool = all {
    phase == "running",
    not(stopPending),
    generation' = generation + 1,
    instState' = 0,
    processedSeq' = nextProcessed,
    rewound' = (rewound or nextProcessed < processedSeq),
    ctd' = ctd,
    phase' = phase,
    mailbox' = mailbox,
    stopPending' = stopPending,
    lastSeq' = lastSeq,
    snapState' = snapState,
    snapGen' = snapGen,
    terminated' = terminated,
    keepReader,
    staleRead' = staleRead,
    probeLeak' = probeLeak,
    overtaken' = overtaken,
    directStopUnsettled' = directStopUnsettled,
    notified' = notified,
    userSent' = userSent,
    userDone' = userDone,
    rearm,
    keepCaller,
  }

  action restart = restartWith(processedSeq)

  // `post_restart` fails, and the supervisor stops the actor.
  action restartFails = all {
    phase == "running",
    not(stopPending),
    finishStop(true, true),
  }

  action notifyWatchersWhen(ready: bool): bool = all {
    ready,
    not(notified),
    notified' = true,
    keepActor,
    keepHandle,
    keepReader,
    keepGhosts,
    userSent' = userSent,
    userDone' = userDone,
    keepTime,
    keepCaller,
  }

  action notifyWatchers = notifyWatchersWhen(terminated)

  // `TestActorRef.receive`: the behaviour runs once, outside the mailbox,
  // and leaves the queued items where they are. On CallingThread (`ctd`), a
  // self-stop settles synchronously unless `skipsSystemRun` injects the
  // pre-#259 bug.
  action directReceiveWith(selfStop: bool, skipsSystemRun: bool): bool = all {
    not(reading),
    phase == "running",
    not(stopPending),
    ctd' = ctd,
    val stopsNow = ctd and selfStop and not(skipsSystemRun)
    all {
      phase' = if (stopsNow) "stopped" else phase,
      mailbox' = if (stopsNow) List() else mailbox,
      stopPending' = if (stopsNow) false else selfStop,
      terminated' = if (stopsNow) true else terminated,
      directStopUnsettled' = (directStopUnsettled or (ctd and selfStop and skipsSystemRun)),
    },
    probeLeak' = probeLeak,
    generation' = generation,
    instState' = instState + 1,
    processedSeq' = processedSeq,
    lastSeq' = lastSeq,
    snapState' = snapState,
    snapGen' = snapGen,
    keepReader,
    rewound' = rewound,
    staleRead' = staleRead,
    overtaken' = overtaken,
    notified' = notified,
    userSent' = userSent,
    userDone' = userDone,
    keepTime,
    keepCaller,
  }

  action directReceive(selfStop: bool): bool = directReceiveWith(selfStop, false)

  action bugDirectSkipsSystemRun(selfStop: bool): bool = directReceiveWith(selfStop, true)


  // The read returns: a stopped actor makes it panic ("underlying actor is
  // terminated"); otherwise it returns the snapshot its probe took.
  action finishRead = all {
    readReady,
    reading' = false,
    target' = target,
    staleRead' = (staleRead or (not(terminated) and not(snapGen == generation and snapState == instState))),
    keepActor,
    keepHandle,
    rewound' = rewound,
    probeLeak' = probeLeak,
    overtaken' = overtaken,
    directStopUnsettled' = directStopUnsettled,
    notified' = notified,
    userSent' = userSent,
    userDone' = userDone,
    keepTime,
    keepCaller,
  }

  action idle = all {
    keepActor,
    keepHandle,
    keepReader,
    keepGhosts,
    notified' = notified,
    userSent' = userSent,
    userDone' = userDone,
    keepTime,
    keepCaller,
  }

  // The clock advances one tick. The `ReceiveTimeout` due by then is
  // delivered when nothing waits in the mailbox; otherwise it waits behind
  // what is queued.
  action tick = all {
    clock < MaxClock,
    not(stopPending),
    val now = clock + 1
    val fires = phase == "running" and timeout > 0 and now >= deadline and mailbox.length() == 0
    all {
      clock' = now,
      timeout' = timeout,
      deadline' = if (fires) now + timeout else deadline,
      influencedAt' = if (fires) now else influencedAt,
      timeouts' = if (fires) timeouts + 1 else timeouts,
    },
    keepActor,
    keepHandle,
    keepReader,
    keepGhosts,
    notified' = notified,
    userSent' = userSent,
    userDone' = userDone,
    keepCaller,
  }

  // What a check of the end of the actor answers caller `c`. With
  // `borrows`, the check borrows the system, as before #384, and a caller
  // inside a `receive` or on another thread is refused.
  def endCheck(c: str, borrows: bool): str =
    if (borrows and c != "test") "refused" else if (phase == "stopped") "terminated" else "live"

  action answerWith(result: str, refusedEnd: bool): bool = all {
    answer' = result,
    checkRefused' = (checkRefused or refusedEnd),
    keepActor,
    keepHandle,
    keepReader,
    keepGhosts,
    notified' = notified,
    userSent' = userSent,
    userDone' = userDone,
    keepTime,
  }

  // `TestActorRef::is_terminated` from caller `c`.
  action checkFromWith(c: str, borrows: bool): bool = all {
    not(reading),
    Callers.contains(c),
    phase != "pending",
    val result = endCheck(c, borrows)
    answerWith(result, result == "refused"),
  }

  action checkFrom(c: str): bool = checkFromWith(c, false)

  // A probe read (`underlying_snapshot`, `receive_timeout`) from caller `c`
  // of a stopped actor, which ends at once, or of a running actor from
  // another thread (#1224: permit removed, concurrent read succeeds).
  action snapshotFromWith(c: str, borrows: bool): bool = all {
    not(reading),
    Callers.contains(c),
    phase == "stopped" or (c == "other" and phase == "running"),
    val result = endCheck(c, borrows)
    answerWith(result, result == "refused"),
  }

  action snapshotFrom(c: str): bool = snapshotFromWith(c, false)

  action step =
    if (readReady) finishRead
    else any {
      start,
      startFails,
      sendUser,
      startRead,
      deliverHead,
      requestStop,
      processStop,
      restart,
      restartFails,
      notifyWatchers,
      nondet selfStop = Set(true, false).oneOf()
      directReceive(selfStop),
      tick,
      nondet c = Callers.oneOf()
      any { checkFrom(c), snapshotFrom(c) },
      idle,
    }

  // ---- Invariants. ----

  // I4: the processed number never goes back and never passes the last
  // probe sent; a probe is processed only after every user message sent
  // before it.
  val sequenceMonotonic = not(rewound) and processedSeq <= lastSeq
  val probesKeepOrder = not(overtaken)
  // I5, I6: a read that returns sees the instance that processes its probe.
  val readsSeeCurrent = not(staleRead)
  // I7: a read never waits for a probe that can no longer be processed.
  val readNeverStuck =
    not(reading) or processedSeq >= target or terminated
      or (phase != "stopped" and mailbox.indices().exists(i => mailbox[i].probe and mailbox[i].seq == target))
  // I7: the probes of a stopped actor are not published as dead letters.
  val noProbeLeak = not(probeLeak)
  // I7: the handle is marked before any watcher learns of the stop.
  val handleBeforeWatchers = not(notified) or terminated
  // #515: the next `ReceiveTimeout` is due one period after the last message
  // that influenced it; a read of a started actor is not one.
  val deadlineFollowsInfluence = phase != "running" or timeout == 0 or deadline == influencedAt + timeout
  // #384: every caller learns whether the actor has ended.
  val endChecksAnswer = not(checkRefused)
  // #259, #1972: CallingThread starts the actor synchronously at creation and
  // settles a self-stop inside `directReceive` before returning.
  val callingThreadStartsRunning = ctd implies phase != "pending"
  val directStopSettles = not(directStopUnsettled)

  val invariant = sequenceMonotonic
    and probesKeepOrder
    and readsSeeCurrent
    and readNeverStuck
    and noProbeLeak
    and handleBeforeWatchers
    and deadlineFollowsInfluence
    and endChecksAnswer
    and callingThreadStartsRunning
    and directStopSettles

  // ---- Bugs the negative controls inject. ----

  // The stop publishes the queued probes as dead letters.
  action bugProbeToDeadLetters = all {
    stopPending,
    phase != "stopped",
    finishStop(false, true),
  }

  // The stop does not mark the handle, so a read waits for nothing.
  action bugStopWithoutMark = all {
    stopPending,
    phase != "stopped",
    finishStop(true, false),
  }

  // A read that does not send a probe and trusts the last number.
  action bugReadWithoutProbe = all {
    not(reading),
    reading' = true,
    target' = processedSeq,
    keepActor,
    keepHandle,
    keepGhosts,
    notified' = notified,
    userSent' = userSent,
    userDone' = userDone,
    keepTime,
    keepCaller,
  }

  // A restart that resets the processed number.
  action bugSequenceRewind = restartWith(0)

  // The control-aware queue lets the probe overtake user messages.
  action bugProbeOvertakes = deliverAt(1)

  // Watchers are told while the stop is still pending.
  action bugNotifyBeforeHandle = notifyWatchersWhen(stopPending)

  // A read of a started actor moves the receive timeout (#515).
  action bugReadRearms = deliverAtWith(0, true)

  // The check of the end borrows the system (#384).
  action bugCheckBorrows(c: str): bool = checkFromWith(c, true)

  // ---- Runs. ----

  // I4, I5: a read after two messages sees both of them (hand-driven dispatcher).
  run readSeesProcessedMessagesTest =
    initWith(false, 0)
      .then(start)
      .then(sendUser)
      .then(sendUser)
      .then(startRead)
      .then(deliverHead)
      .then(deliverHead)
      .then(deliverHead)
      .expect(readReady and processedSeq == 1 and snapState == 2)
      .then(finishRead)
      .expect(not(reading) and invariant)

  // I4: a probe sent before the start waits for the start (hand-driven dispatcher).
  run probeWaitsForStartTest =
    initWith(false, 0)
      .then(startRead)
      .expect(not(readReady) and readNeverStuck)
      .then(start)
      .then(deliverHead)
      .then(finishRead)
      .expect(processedSeq == 1 and snapGen == 0 and invariant)

  // I6: after a restart a new read sees the new instance, and the number
  // goes on from where it was (hand-driven dispatcher).
  run restartReadSeesNewInstanceTest =
    initWith(false, 0)
      .then(start)
      .then(sendUser)
      .then(deliverHead)
      .then(startRead)
      .then(deliverHead)
      .then(finishRead)
      .then(restart)
      .then(startRead)
      .then(deliverHead)
      .then(finishRead)
      .expect(processedSeq == 2 and snapGen == 1 and snapState == 0 and invariant)

  // I7: a stop with a probe in flight ends the read instead of leaving it
  // waiting, and drops the probe without a dead letter (hand-driven dispatcher).
  run stopWithProbeInFlightTest =
    initWith(false, 0)
      .then(start)
      .then(startRead)
      .then(requestStop)
      .then(processStop)
      .expect(readReady and terminated and invariant)
      .then(finishRead)
      .then(notifyWatchers)
      .expect(notified and invariant)

  // I7: a restart whose `post_restart` fails stops the actor; the read
  // panics instead of returning the old snapshot (hand-driven dispatcher).
  run restartFailureStopsTest =
    initWith(false, 0)
      .then(start)
      .then(startRead)
      .then(restartFails)
      .expect(readReady and terminated and invariant)

  // I7: a start that fails stops the actor, as Pekko's supervisor stops a
  // child whose creation failed; the read in flight ends instead of
  // waiting, and the watchers learn of the stop after the mark.
  run startFailureStopsTest =
    initWith(false, 0)
      .then(sendUser)
      .then(startRead)
      .then(startFails)
      .expect(readReady and terminated and mailbox == List() and invariant)
      .then(finishRead)
      .then(notifyWatchers)
      .expect(notified and invariant)

  // `TestActorRef.receive` runs the behaviour without the mailbox: the
  // message already queued stays there until the mailbox hands it over.
  run directReceiveKeepsTheQueueTest =
    initWith(false, 0)
      .then(start)
      .then(sendUser)
      .then(directReceive(false))
      .then(idle)
      .expect(instState == 1 and mailbox.length() == 1 and invariant)
      .then(deliverHead)
      .expect(instState == 2 and mailbox == List() and invariant)

  // I11: elsewhere than on the calling-thread dispatcher, the stop that
  // `receive` queued waits for the mailbox's own run, which then stops the
  // actor.
  run directReceiveStopWaitsForTheMailboxTest =
    initWith(false, 0)
      .then(start)
      .then(directReceive(true))
      .expect(stopPending and not(terminated) and invariant)
      .then(processStop)
      .expect(terminated and phase == "stopped" and invariant)

  // I11 (#259, #1972): on the default calling-thread dispatcher, a self-stop
  // queued inside `TestActorRef.receive` runs synchronously before `receive`
  // returns (`CallingThreadDispatcher.scala:223-230`).
  run directReceiveStopsOnCallingThreadTest =
    initWith(true, 0)
      .then(directReceive(true))
      .expect(terminated and phase == "stopped" and not(stopPending) and invariant)

  // I4, I5 (#259, #1972): on the default calling-thread dispatcher, `tell`
  // runs synchronously and a subsequent read sees the updated state at once.
  run callingThreadReadSeesSyncMessagesTest =
    initWith(true, 0)
      .then(sendUser)
      .then(sendUser)
      .expect(instState == 2 and mailbox == List() and invariant)
      .then(startRead)
      .then(finishRead)
      .expect(snapState == 2 and snapGen == 0 and invariant)

  // Negative control (#1972): old pre-#259 behaviour left a CallingThread
  // actor `pending` after `init`, violating `callingThreadStartsRunning`.
  run bugCallingThreadPendingAfterInitTest =
    initWith(false, 0)
      .then(all {
        ctd' = true,
        phase' = "pending",
        generation' = generation,
        instState' = instState,
        mailbox' = mailbox,
        stopPending' = stopPending,
        keepHandle,
        keepReader,
        keepGhosts,
        notified' = notified,
        userSent' = userSent,
        userDone' = userDone,
        keepTime,
        keepCaller,
      })
      .expect(not(callingThreadStartsRunning) and not(invariant))

  // Negative control (#1972): old pre-#259 behaviour left a self-stop from
  // `directReceive` unsettled on CallingThread until the system was driven.
  run bugDirectSkipsSystemRunTest =
    initWith(true, 0)
      .then(bugDirectSkipsSystemRun(true))
      .expect(not(directStopSettles) and not(invariant))

  run bugProbeToDeadLettersTest =
    initWith(false, 0)
      .then(start)
      .then(startRead)
      .then(requestStop)
      .then(bugProbeToDeadLetters)
      .expect(not(noProbeLeak))

  run bugStopWithoutMarkTest =
    initWith(false, 0)
      .then(start)
      .then(startRead)
      .then(requestStop)
      .then(bugStopWithoutMark)
      .expect(not(readNeverStuck))

  run bugReadWithoutProbeTest =
    initWith(false, 0)
      .then(start)
      .then(startRead)
      .then(deliverHead)
      .then(finishRead)
      .then(restart)
      .then(bugReadWithoutProbe)
      .then(finishRead)
      .expect(not(readsSeeCurrent))

  run bugSequenceRewindTest =
    initWith(false, 0)
      .then(start)
      .then(startRead)
      .then(deliverHead)
      .then(finishRead)
      .then(bugSequenceRewind)
      .expect(not(sequenceMonotonic))

  run bugProbeOvertakesTest =
    initWith(false, 0)
      .then(start)
      .then(sendUser)
      .then(startRead)
      .then(bugProbeOvertakes)
      .expect(not(probesKeepOrder))

  run bugNotifyBeforeHandleTest =
    initWith(false, 0)
      .then(start)
      .then(requestStop)
      .then(bugNotifyBeforeHandle)
      .expect(not(handleBeforeWatchers))

  // #384 (#1972): the end of the actor is read on the default CallingThread
  // dispatcher from the test, from inside another actor's `receive`, and from
  // another thread while that `receive` drives the system.
  run endCheckFromEveryCallerTest =
    initWith(true, 0)
      .then(checkFrom("test")).expect(answer == "live")
      .then(checkFrom("inside")).expect(answer == "live")
      .then(checkFrom("other")).expect(answer == "live")
      .then(snapshotFrom("other")).expect(answer == "live")
      .then(requestStop)
      .then(processStop)
      .then(checkFrom("test")).expect(answer == "terminated")
      .then(checkFrom("inside")).expect(answer == "terminated")
      .then(checkFrom("other")).expect(answer == "terminated")
      .then(snapshotFrom("inside")).expect(answer == "terminated")
      .then(snapshotFrom("other")).expect(answer == "terminated" and invariant)

  // #515 (#1972): a read of the started CallingThread actor leaves the receive
  // timeout where the start put it, and each `ReceiveTimeout` sets the next one
  // a period on.
  run startedReadKeepsTheDeadlineTest =
    initWith(true, Period)
      .then(tick)
      .then(startRead)
      .then(finishRead)
      .expect(deadline == Period)
      .then(tick).expect(timeouts == 1)
      .then(tick)
      .then(tick).expect(timeouts == 2 and invariant)

  // #515: a probe sent before the start moves the deadline when it is
  // handled (hand-driven dispatcher).
  run unstartedReadRearmsTheDeadlineTest =
    initWith(false, Period)
      .then(startRead)
      .then(start)
      .then(tick)
      .then(deliverHead)
      .then(finishRead)
      .expect(deadline == 1 + Period and timeouts == 0 and invariant)

  run bugReadRearmsTest =
    initWith(false, Period)
      .then(start)
      .then(tick)
      .then(startRead)
      .then(bugReadRearms)
      .expect(not(deadlineFollowsInfluence))

  run bugCheckBorrowsTest =
    initWith(true, 0)
      .then(bugCheckBorrows("inside"))
      .expect(not(endChecksAnswer))
}
