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

// DeathWatch protocol for stage 4c-1 of #255 (#234): system-message Watch,
// Unwatch, and DeathWatchNotification, per-cell DeathWatch state, closed
// mailbox replies, T1 unwatch on terminate, and T4 parent-first notification.
// #890 adds a watch on a cell of another actor system (#449) and the default
// preRestart, which unwatches each child before it stops it (#400).
// #2410 adds the watch asked for from outside the watcher's own run: the request
// is a message to the watcher, and no thread writes the tables of another actor.
//
// Correspondence with Apache Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f)
// and fraktor-actor (stage 4c-1 target):
//
// | Model action / state | Pekko v2.0.0 source                                          | fraktor-actor (4c-1)                                    |
// |----------------------|--------------------------------------------------------------|---------------------------------------------------------|
// | watch(s, t)          | dungeon/DeathWatch.scala:36-66 (watch, watchWith)            | ActorContext::watch / watch_with -> DeathWatch::watch   |
// | unwatch(s, t, uid)   | dungeon/DeathWatch.scala:68-80 (unwatch)                     | ActorContext::unwatch -> DeathWatch::unwatch            |
// | deliverWatch(t)      | dungeon/DeathWatch.scala:183-197 (addWatcher)                | Executor::handle_system(Watch) -> add_watcher           |
// |                      | ActorCell.scala (systemInvoke)                               |                                                         |
// | deliverUnwatch(t)    | dungeon/DeathWatch.scala:199-216 (remWatcher)                | Executor::handle_system(Unwatch) -> rem_watcher         |
// |                      | ActorCell.scala (systemInvoke)                               |                                                         |
// | deliverDWN(s)        | dungeon/DeathWatch.scala:100-124 (watchedActorTerminated)    | Executor::handle_system(DeathWatchNotification)         |
// |                      | dungeon/FaultHandling.scala:274-301 (handleChildTerminated)  | -> watched_actor_terminated, handle_child_terminated    |
// | receiveTerminated(s) | dungeon/DeathWatch.scala:82-95 (receivedTerminated)          | Executor::invoke (Terminated + terminated_queued)       |
// |                      | ActorCell.scala (invoke)                                     |                                                         |
// | beginStop(t)         | dungeon/FaultHandling.scala:180-211 (terminate)              | Executor::handle_terminate -> unwatch_watched_actors    |
// |                      | dungeon/DeathWatch.scala:166-176 (unwatchWatchedActors)      |                                                         |
// | finishStop(t)        | dungeon/FaultHandling.scala:256-272 (finishTerminate)        | Executor::finish_terminate -> tell_watchers_we_died     |
// |                      | dungeon/DeathWatch.scala:134-164 (tellWatchersWeDied)        |                                                         |
// | routeClosed(t)       | ActorRef.scala:643-728 (EmptyLocalActorRef,                  | Executor::route_closed_system_message,                  |
// |                      | DeadLetterActorRef.specialHandle)                            | DeadLettersShared::route_system_undeliverable           |
// | restart(t)           | dungeon/FaultHandling.scala:92-114 (faultRecreate)           | the supervisor's Restart -> Actor::pre_restart          |
// |                      | Actor.scala:627-633 (preRestart: unwatch, then stop, each    | (default: unwatch, then stop, each child)               |
// |                      | child)                                                       |                                                         |
// | failChild            | FaultHandling.scala:56-62, 668-677 (one-for-one retries)      | SupervisorStrategy::one_for_one -> Recreate or stop    |
// | recreateChild        | DeathWatchSpec.scala:46-59, 247-254 (NKOTBWatcher)            | Executor::spawn_child with the freed child name         |
// | injectExternalDWN    | DeathWatchSpec.scala:256-265 (sendSystemMessage(DWN))        | ActorRef::send_death_watch_notification (#1309, #1792)  |
// | askWatch(s, t)       | ActorRefProvider.scala:624-625 (sendSystemMessage of a       | Executor::watch / unwatch -> SystemMessage::Watch /     |
// | askUnwatch(s, t)     | Watch to its watcher, for the guardians)                     | Unwatch to the watcher (#2410)                          |
// | deliverAsked(s)      | dungeon/DeathWatch.scala:192-193, 210-211 (the second        | Executor::handle_system -> add_watcher / rem_watcher    |
// |                      | branches of addWatcher and remWatcher)                       | -> cell_watch / cell_unwatch                            |
// | askStop(t)           | dungeon/Dispatch.scala:168-170 (stop)                        | Executor::stop -> SystemMessage::Terminate              |
// | deliverStop(t)       | dispatch/Mailbox.scala:303-347 (processAllSystemMessages;    | Mailbox::process_all_system_messages; those behind the  |
// |                      | 318-341: what is left behind a Terminate goes to the dead    | Terminate go through route_closed_system_message        |
// |                      | letters), 354-368 (cleanUp)                                  |                                                         |
// | unconfirmed          | ActorRef.scala:665-671, 717-724 (existenceConfirmed = false) | Executor::route_closed_system_message                   |
// | watching / watchedBy | dungeon/DeathWatch.scala:28-33 (watching, watchedBy,         | ActorCell.death_watch (DeathWatch: watching,            |
// | / terminatedQueued   | terminatedQueued)                                            | watched_by, terminated_queued)                          |
// | stoppedWatcherReceivesTerminated (#1922) | DeathWatchSpec.scala:134-142 (notify with one    | Executor::handle_system(DWN) -> Terminated delivery     |
// |                      | Terminated message when an Actor is stopped)                 | (quiescent safety projection of EARS-DW-017)            |
//
// Scope and limitations (what this model intentionally omits):
// - Temporal liveness ("eventually Terminated arrives"): the current
//   Apalache-based `quint verify` (`quint-verify.yml`) cannot check `temporal`
//   properties non-interactively, so temporal reachability is owned by the
//   ported Rust Spec (`crates/actor/bundle/tests/death_watch_spec.rs:312-324`).
//   Its quiescent safety projection (`stoppedWatcherReceivesTerminated`: an
//   owed stop notification is never silently dropped between `deliverDWN` and
//   `receiveTerminated`) and the other safety properties are enforced by
//   `invariant` (#1789, #1790, #1791, #1792, #1797, #1922).
// - Locks, worker threads, and Drop / memory-reclamation ordering.
// - Remote AddressTerminated notifications. A watch across two actor
//   systems of one process is modelled (#449): Pekko sends the Watch to the
//   watchee's own cell (DeathWatch.scala:36-66) whatever system it is in.
// - Actor instance construction and suspension during restart
//   (dungeon/FaultHandling.scala:278-303). Parent restart covers the default
//   preRestart; a leaf's successful restart keeps its ActorRef and watch state.
// - DeathPactException when Terminated is unhandled (#219).
// - Identify / ActorIdentity (#397) and wildcard ActorSelection (stage 4c-3).
// - System-message replay closing mid-drain (#445).
// - Custom watch_with payload replacement and stash/unstash (covered by
//   bounded_stash.qnt and Rust integration tests).
// - Non-cell FunctionRef / guardian internals (modeled only at the
//   deadLetters / closed-mailbox boundary).
// - The notice of watchWith: a request from outside carries none
//   (dispatch/sysmsg/SystemMessage.scala:258), and a watcher that already
//   watches the target with a message fails (DeathWatch.scala:126-132). The Rust
//   tests outside_watch_test and user_guardian_watch_test check it (#2410).
//
// Deliberate changes to the Pekko steps of a watch from outside (#2410):
// - Pekko sends such a request only for its guardians, before they get other
//   messages. fraktor also has ActorSystem::watch, so askWatch and askUnwatch take
//   any watcher at any moment.
// - The dead letters answer the messages behind a Terminate after the watchers
//   were told (Mailbox.scala:318-341), and those that arrive during that last run
//   before it (cleanUp, Mailbox.scala:354-368). finishStop(t) is one step, so
//   routeClosed(t) always answers after it. The order shows only to a watcher that
//   t knew and that unwatched and watched t again during the last run of t: the
//   first notice it gets does not confirm the existence of t, and here it does.
// - `step` has no queued request. Handling a request is watch or unwatch at a later
//   moment, by an open or a stopping watcher, and `step` has both. Queued requests
//   in `step` nearly double the CPU time of Apalache for five steps, from 34 s to 62 s,
//   and quint-verify/death_watch.json allows 60 s. The simulator takes them
//   (stepWithRequests), and the replays do.
module death_watch_model {
  // Compact integer phase codes (avoids Apalache Variant-in-Map overhead, #1930):
  //   0 = Open, 1 = Stopping, 2 = Closed
  pure val PhaseOpen = 0
  pure val PhaseStopping = 1
  pure val PhaseClosed = 2
  pure val MaxChildRestarts = 2

  // Split in-flight system messages into watchSys (Watch/Unwatch) and dwnSys (DWN),
  // sharing monotonic nextSeq for exact cross-kind FIFO order and duplicate preservation (#1930).
  // Splitting isolates DWN provenance (finishStop/routeClosed/injectExternalDWN) from
  // Watch/Unwatch traffic so Apalache verifies noticeOnlyAfterStop without scanning Watch/Unwatch.
  //   WatchMsg: (dst=watchee, kind: 0=Watch|1=Unwatch, actor=watcher, seq)
  //   #2410: also (dst=watcher, kind: 3=Watch|4=Unwatch, actor=watchee, seq) for
  //   what is asked from outside, and (dst, kind: 5=Terminate, actor=dst, seq).
  //   DwnMsg:   (dst=watcher, actor=watchee, notifiesParent, uid, seq)
  type WatchMsg = (str, int, str, int)
  type DwnMsg = (str, str, bool, int, int)

  // Flat normal-mailbox Terminated entry: (dst=watcher, actor=watchee, uid, seq).
  type TermMsg = (str, str, int, int)
  // Per-ActorRef (watcher, watchee, uid) key matching Pekko's terminatedQueued
  // Map[ActorRef, Option[Any]] (DeathWatch.scala:32, 82-94, 118-120).
  type TermKey = (str, str, int)

  // Compact integer dead-letter event codes (avoids Apalache Variant overhead, #1930):
  //   0 = None, 1 = Suppressed("DWN"), 2 = Dead("Watch"), 3 = Dead("Unwatch"),
  //   4 = Suppressed("Unwatch"), 5 = Dead("DWN")
  pure val EvNone = 0
  pure val EvSuppressedDwn = 1
  pure val EvDeadWatch = 2
  pure val EvDeadUnwatch = 3
  pure val EvSuppressedUnwatch = 4
  pure val EvDeadDwn = 5

  // Actors:
  //   "p" - parent cell of "c"
  //   "c" - child cell of "p"
  //   "w" - external watcher cell
  //   "x" - initially closed cell
  //   "d" - deadLetters endpoint
  //   "o" - cell of another actor system
  pure val LiveInitCells = Set("p", "c", "w", "o")
  pure val Cells = Set("p", "c", "w", "x", "o")
  pure val Actors = Set("p", "c", "w", "x", "d", "o")
  pure val OtherSystem = Set("o")
  // Scope exclusion for Apalache step (#1930): "o" (the second general Open
  // cell, representing another actor system) is excluded from step's actor
  // selection sets so interactions between two general Open cells ("w" and "o",
  // such as watch("w", "o") or interleavings involving both "w" and "o") are
  // not explored by Apalache step. Reason: including "o" in step expands
  // max_steps=6 Full verification to ~116s (exceeding the <90s budget), whereas
  // excluding "o" keeps PR (max_steps=5) <= 48s and Full (max_steps=6) < 90s.
  // General-cell behavior against "p"/"c"/"x"/"d" is still verified via "w",
  // and cross-system watch/stop/delivery on "o" is checked by
  // crossSystemWatchWitnessTest and foreignWatchAnsweredAsClosedTest.
  pure val StepLiveCells = Set("p", "c", "w")
  pure val StepCells = Set("p", "c", "w", "x")
  pure val StepActors = Set("p", "c", "w", "x", "d")

  pure val KindWatch = 0
  pure val KindUnwatch = 1
  pure val KindDWN = 2
  pure val KindAskedWatch = 3
  pure val KindAskedUnwatch = 4
  pure val KindTerminate = 5

  pure def sameSystem(a: str, b: str): bool =
    OtherSystem.contains(a) == OtherSystem.contains(b)

  var phase: str -> int
  // Flat relation sets (watcher, watchee) / (watchee, watcher) instead of Map-of-Set (#1930).
  var watching: Set[(str, str)]
  var watchedBy: Set[(str, str)]
  // Split in-flight system message sets with shared per-enqueue monotonic seq for FIFO order (#1930).
  var watchSys: Set[WatchMsg]
  var dwnSys: Set[DwnMsg]
  var normalMsgs: Set[TermMsg]
  // Authorized (watcher, watchee, uid) key mirroring Pekko's terminatedQueued
  // (DeathWatch.scala:32, 82-94, 118-120): same-UID re-watch shares the key so
  // the head mailbox entry delivers first, while a different UID does not match.
  var terminatedQueued: Set[TermKey]
  // Linear 1-delivery permit per queued Terminated key, independent of
  // terminatedQueued: granted by deliverDWN when a valid watch enqueues a new
  // active Terminated key, revoked when its watch cycle or receiver ends,
  // and consumed per-key by receiveTerminated so re-watching before
  // receiveTerminated preserves the new cycle and cannot refill a kept entry.
  var termDeliveryBudget: Set[TermKey]
  // #2127: per-message seqs already delivered by receiveTerminated so a kept
  // FIFO head cannot be re-delivered even after unwatch -> watch -> DWN grants
  // a fresh same-UID permit (while undelivered cancelled heads stay allowed).
  var deliveredTermSeqs: Set[int]
  var nextSeq: int
  // Per-actor count of queued normal Terminated messages (observed by MBT).
  var normal: str -> int
  var childHeld: bool
  var parentDwnHandled: bool
  // Observer logs for MBT replay (not scanned by invariants).
  // Each delivered entry is (watcher, watchee, childWasAlreadyFreed, uid).
  var delivered: List[(str, str, bool, int)]
  var deadLetters: List[int]
  // Parent's preRestart stopped child "c", and "p" has not watched "c" again since.
  var parentRestartUnwatched: bool
  // #1542 (UidClashTest): incarnation UID of "c" (all other actors keep UID 1)
  // and the UID of "c" each watcher is currently watching.
  var childUid: int
  var childRestarts: int
  var watchingChildUid: str -> int
  // Safety-monitor state updated from actual action transitions (no list scans in Apalache, #1930).
  var badClosedWatch: bool
  var badDeadWatch: bool
  var badDeadUnwatch: bool
  var badDeadDwn: bool
  var parentDeliveredBeforeChildFreed: bool
  // #2127 (EARS-DW-007): true if any finishStop batch for child "c" assigned
  // a non-parent watcher DWN a seq <= the parent DWN's seq.
  var watcherDwnBeforeParent: bool
  var deliveredWhileLive: bool
  var staleUidDelivered: bool
  var spuriousTerminatedQueued: bool
  var unqueuedTerminatedDelivered: bool
  var duplicateFinishDwn: bool
  var missedFinishDwn: bool
  var sentFinishDwn: Set[(str, str)]
  // #1922 (EARS-DW-017): (watcher, watchee, uid) triples owed a Terminated after
  // finishStop(watchee) while watcher stays Open and has not unwatched.
  var owedTerminated: Set[(str, str, int)]
  // #2410: seqs of the notices (a DWN, and the Terminated it leaves in the
  // normal mailbox) with existenceConfirmed = false, which only a closed
  // mailbox sends (ActorRef.scala:665-671, 717-724).
  var unconfirmed: Set[int]
  // existenceConfirmed of each entry of `delivered` (observed by MBT).
  var deliveredConfirmed: List[bool]
  // #2410: an actor began to stop and kept an entry in watching.
  var stopKeptWatching: bool

  pure def zeroLiveMap: str -> int =
    LiveInitCells.mapBy(_ => 0)

  pure def initPhase: str -> int =
    Map("p" -> PhaseOpen, "c" -> PhaseOpen, "w" -> PhaseOpen, "x" -> PhaseClosed, "d" -> PhaseClosed, "o" -> PhaseOpen)

  pure def uidOf(cu: int, a: str): int =
    if (a == "c") cu else 1

  pure def mkWatch(dst: str, w: str, seq: int): WatchMsg =
    (dst, KindWatch, w, seq)

  pure def mkUnwatch(dst: str, w: str, seq: int): WatchMsg =
    (dst, KindUnwatch, w, seq)

  pure def mkDwn(dst: str, a: str, np: bool, u: int, seq: int): DwnMsg =
    (dst, a, np, u, seq)

  pure def isEarliestSys(ws: Set[WatchMsg], ds: Set[DwnMsg], dst: str, seq: int): bool =
    ws.forall(o => o._1 != dst or seq <= o._4) and ds.forall(o => o._1 != dst or seq <= o._5)

  pure def hasStaleUidEnqueued(
    added: Set[TermMsg],
    watchingSet: Set[(str, str)],
    watchingUidMap: str -> int
  ): bool =
    added.exists(m =>
      watchingSet.contains((m._1, m._2)) and m._2 == "c" and watchingUidMap.get(m._1) != m._3
    )

  pure def hasSpuriousTerminatedEnqueued(
    added: Set[TermMsg],
    watchingSet: Set[(str, str)],
    phaseMap: str -> int
  ): bool =
    added.exists(m =>
      not(watchingSet.contains((m._1, m._2))) or phaseMap.get(m._1) != PhaseOpen
    )

  pure def appendDeadEvent(log: List[int], ev: int): List[int] =
    if (ev == EvNone) log else log.append(ev)

  pure def isBadDeadWatch(ev: int): bool =
    ev == EvDeadWatch

  pure def isBadDeadUnwatch(ev: int): bool =
    ev == EvDeadUnwatch or ev == EvSuppressedUnwatch

  pure def isBadDeadDwn(ev: int): bool =
    ev == EvDeadDwn

  // #2127 (EARS-DW-007): checks within a finishStop batch for child "c" that
  // every non-parent watcher DWN has a strictly larger seq than the parent DWN.
  pure def hasWatcherDwnBeforeParent(t: str, batch: Set[DwnMsg], parentSeq: int): bool =
    t == "c" and batch.exists(m => m._2 == t and not(m._3) and m._5 <= parentSeq)

  // #2127: checks from the actual DWNs emitted by a closed-mailbox Watch
  // transition that a required reply matches (watcher, watchee, false, uid).
  pure def isMissingClosedWatchDwn(
    shouldAnswer: bool,
    watcher: str,
    watchee: str,
    u: int,
    addedDwn: Set[DwnMsg]
  ): bool =
    shouldAnswer and not(addedDwn.exists(d =>
      d._1 == watcher and d._2 == watchee and not(d._3) and d._4 == u
    ))

  action init: bool = all {
    phase' = initPhase,
    watching' = Set(),
    watchedBy' = Set(),
    watchSys' = Set(),
    dwnSys' = Set(),
    normalMsgs' = Set(),
    terminatedQueued' = Set(),
    termDeliveryBudget' = Set(),
    deliveredTermSeqs' = Set(),
    nextSeq' = 0,
    normal' = zeroLiveMap,
    childHeld' = true,
    parentDwnHandled' = false,
    delivered' = List(),
    deadLetters' = List(),
    parentRestartUnwatched' = false,
    childUid' = 1,
    childRestarts' = 0,
    watchingChildUid' = zeroLiveMap,
    badClosedWatch' = false,
    badDeadWatch' = false,
    badDeadUnwatch' = false,
    badDeadDwn' = false,
    parentDeliveredBeforeChildFreed' = false,
    watcherDwnBeforeParent' = false,
    deliveredWhileLive' = false,
    staleUidDelivered' = false,
    spuriousTerminatedQueued' = false,
    unqueuedTerminatedDelivered' = false,
    duplicateFinishDwn' = false,
    missedFinishDwn' = false,
    sentFinishDwn' = Set(),
    owedTerminated' = Set(),
    unconfirmed' = Set(),
    deliveredConfirmed' = List(),
    stopKeptWatching' = false,
  }

  action keepNotices: bool = all {
    unconfirmed' = unconfirmed,
    deliveredConfirmed' = deliveredConfirmed,
    stopKeptWatching' = stopKeptWatching,
  }

  // Action 1: ActorContext::watch / watch_with (DeathWatch.scala:36-66).
  // Optimistically inserts (s, t) into watching before sending Watch(s, t),
  // to t's own cell even when t is in another actor system.
  // A stopping actor can watch too: from its postStop (FaultHandling.scala:254),
  // or because it is asked to (deliverAsked, #2410).
  action watch(s: str, t: str): bool = all {
    s.in(LiveInitCells),
    t.in(Actors),
    phase.get(s) != PhaseClosed,
    s != t,
    not(watching.contains((s, t))),
    watching' = watching.union(Set((s, t))),
    watchSys' = watchSys.union(Set(mkWatch(t, s, nextSeq))),
    dwnSys' = dwnSys,
    nextSeq' = nextSeq + 1,
    phase' = phase,
    watchedBy' = watchedBy,
    normalMsgs' = normalMsgs,
    terminatedQueued' = terminatedQueued,
    termDeliveryBudget' = termDeliveryBudget,
    deliveredTermSeqs' = deliveredTermSeqs,
    normal' = normal,
    childHeld' = childHeld,
    parentDwnHandled' = parentDwnHandled,
    delivered' = delivered,
    deadLetters' = deadLetters,
    parentRestartUnwatched' =
      if (s == "p" and t == "c") false else parentRestartUnwatched,
    childUid' = childUid,
    childRestarts' = childRestarts,
    watchingChildUid' =
      if (t == "c") watchingChildUid.set(s, childUid) else watchingChildUid,
    badClosedWatch' = badClosedWatch,
    badDeadWatch' = badDeadWatch,
    badDeadUnwatch' = badDeadUnwatch,
    badDeadDwn' = badDeadDwn,
    parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
    watcherDwnBeforeParent' = watcherDwnBeforeParent,
    deliveredWhileLive' = deliveredWhileLive,
    staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
    unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
    duplicateFinishDwn' = duplicateFinishDwn,
    missedFinishDwn' = missedFinishDwn,
    sentFinishDwn' = sentFinishDwn,
    owedTerminated' = owedTerminated,
    keepNotices,
  }

  // Action 2: ActorContext::unwatch (DeathWatch.scala:68-80).
  // Cancels the watch and any queued delivery permission for this ActorRef.
  action unwatch(s: str, t: str, u: int): bool = all {
    s.in(LiveInitCells),
    t.in(Actors),
    phase.get(s) != PhaseClosed,
    s != t,
    val key = (s, t, u)
    val watchedUid = if (t == "c") watchingChildUid.get(s) else 1
    val wasWatching = watching.contains((s, t)) and watchedUid == u
    // An Unwatch sent to an old incarnation's closed mailbox has no effect.
    val sendsUnwatch = wasWatching and u == uidOf(childUid, t)
    all {
      wasWatching or terminatedQueued.contains(key),
      watching' = if (wasWatching) watching.exclude(Set((s, t))) else watching,
      terminatedQueued' = terminatedQueued.exclude(Set(key)),
      termDeliveryBudget' = termDeliveryBudget.exclude(Set(key)),
      deliveredTermSeqs' = deliveredTermSeqs,
      watchSys' = if (sendsUnwatch) watchSys.union(Set(mkUnwatch(t, s, nextSeq))) else watchSys,
      dwnSys' = dwnSys,
      nextSeq' = if (sendsUnwatch) nextSeq + 1 else nextSeq,
      phase' = phase,
      watchedBy' = watchedBy,
      normalMsgs' = normalMsgs,
      normal' = normal,
      childHeld' = childHeld,
      parentDwnHandled' = parentDwnHandled,
      delivered' = delivered,
      deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched,
      childUid' = childUid,
      childRestarts' = childRestarts,
      watchingChildUid' = if (t == "c" and wasWatching) watchingChildUid.set(s, 0) else watchingChildUid,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = watcherDwnBeforeParent,
      deliveredWhileLive' = deliveredWhileLive,
      staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn,
      missedFinishDwn' = missedFinishDwn,
      sentFinishDwn' = sentFinishDwn,
      owedTerminated' = owedTerminated.exclude(Set(key)),
      keepNotices,
    }
  }

  // Action 13 (#2410): a watch or an unwatch asked for from outside the run of
  // the watcher. The message goes to the watcher, as the provider sends it for
  // the guardians (ActorRefProvider.scala:624-625), and touches no table.
  action askWatch(s: str, t: str): bool = sendTo(s, KindAskedWatch, t)

  action askUnwatch(s: str, t: str): bool = sendTo(s, KindAskedUnwatch, t)

  // Action 14 (#2410): ActorCell.stop sends Terminate (dungeon/Dispatch.scala:168-170).
  // A Watch sent after it waits behind it.
  action askStop(t: str): bool = all {
    phase.get(t) != PhaseClosed,
    sendTo(t, KindTerminate, t),
  }

  action sendTo(dst: str, kind: int, a: str): bool = all {
    dst.in(Cells),
    a.in(Actors),
    kind == KindTerminate or dst != a,
    watchSys' = watchSys.union(Set((dst, kind, a, nextSeq))),
    dwnSys' = dwnSys,
    nextSeq' = nextSeq + 1,
    phase' = phase, watching' = watching, watchedBy' = watchedBy,
    normalMsgs' = normalMsgs, terminatedQueued' = terminatedQueued,
    termDeliveryBudget' = termDeliveryBudget,
    deliveredTermSeqs' = deliveredTermSeqs, normal' = normal,
    childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
    delivered' = delivered, deadLetters' = deadLetters,
    parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
    childRestarts' = childRestarts, watchingChildUid' = watchingChildUid,
    badClosedWatch' = badClosedWatch, badDeadWatch' = badDeadWatch,
    badDeadUnwatch' = badDeadUnwatch, badDeadDwn' = badDeadDwn,
    parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
    watcherDwnBeforeParent' = watcherDwnBeforeParent,
    deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
    unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
    duplicateFinishDwn' = duplicateFinishDwn, missedFinishDwn' = missedFinishDwn,
    sentFinishDwn' = sentFinishDwn, owedTerminated' = owedTerminated,
    keepNotices,
  }

  // Action 15 (#2410): the second branches of addWatcher and remWatcher
  // (DeathWatch.scala:192-193, 210-211). The watcher runs watch or unwatch in
  // its own turn, also while it waits for its children to stop. Watching t
  // already, or not watching it, changes nothing.
  action deliverAsked(s: str): bool = all {
    s.in(LiveInitCells),
    phase.get(s) != PhaseClosed,
    watchSys != Set(),
    nondet msg = oneOf(watchSys)
    val t = msg._3
    val pair = (s, t)
    val watches = watching.contains(pair)
    val starts = msg._2 == KindAskedWatch and not(watches)
    val ends = msg._2 == KindAskedUnwatch and watches
    val sent =
      if (starts) Set(mkWatch(t, s, nextSeq))
      else if (ends) Set(mkUnwatch(t, s, nextSeq))
      else Set()
    val key = (s, t, uidOf(childUid, t))
    val cancelled = if (msg._2 == KindAskedUnwatch) Set(key) else Set()
    all {
      msg._1 == s,
      Set(KindAskedWatch, KindAskedUnwatch).contains(msg._2),
      isEarliestSys(watchSys, dwnSys, s, msg._4),
      // The table holds one incarnation of "c" for each watcher, as for watch.
      not(watches) or t != "c" or watchingChildUid.get(s) == childUid,
      watching' =
        if (starts) watching.union(Set(pair))
        else if (ends) watching.exclude(Set(pair))
        else watching,
      watchSys' = watchSys.exclude(Set(msg)).union(sent),
      dwnSys' = dwnSys,
      nextSeq' = if (sent != Set()) nextSeq + 1 else nextSeq,
      terminatedQueued' = terminatedQueued.exclude(cancelled),
      termDeliveryBudget' = termDeliveryBudget.exclude(cancelled),
      owedTerminated' = owedTerminated.exclude(cancelled),
      parentRestartUnwatched' =
        if (starts and pair == ("p", "c")) false else parentRestartUnwatched,
      watchingChildUid' =
        if (t == "c" and starts) watchingChildUid.set(s, childUid)
        else if (t == "c" and ends) watchingChildUid.set(s, 0)
        else watchingChildUid,
      phase' = phase, watchedBy' = watchedBy, normalMsgs' = normalMsgs,
      deliveredTermSeqs' = deliveredTermSeqs, normal' = normal,
      childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
      delivered' = delivered, deadLetters' = deadLetters,
      childUid' = childUid, childRestarts' = childRestarts,
      badClosedWatch' = badClosedWatch, badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch, badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = watcherDwnBeforeParent,
      deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn, missedFinishDwn' = missedFinishDwn,
      sentFinishDwn' = sentFinishDwn,
      keepNotices,
    }
  }

  action deliverWatch(t: str): bool = deliverWatchRequest(t, Set(KindWatch))

  action deliverUnwatch(t: str): bool = deliverWatchRequest(t, Set(KindUnwatch))

  // addWatcher and remWatcher take the same system-mailbox turn
  // (DeathWatch.scala:183-216).
  action deliverWatchRequest(t: str, kinds: Set[int]): bool = all {
    t.in(LiveInitCells),
    phase.get(t) != PhaseClosed,
    watchSys != Set(),
    nondet msg = oneOf(watchSys)
    all {
      msg._1 == t,
      kinds.contains(msg._2),
      isEarliestSys(watchSys, dwnSys, t, msg._4),
      watchSys' = watchSys.exclude(Set(msg)),
      dwnSys' = dwnSys,
      watchedBy' =
        if (msg._2 == KindUnwatch) watchedBy.exclude(Set((t, msg._3)))
        else if (msg._3 != t) watchedBy.union(Set((t, msg._3)))
        else watchedBy,
      phase' = phase,
      watching' = watching,
      normalMsgs' = normalMsgs,
      terminatedQueued' = terminatedQueued,
      termDeliveryBudget' = termDeliveryBudget,
      deliveredTermSeqs' = deliveredTermSeqs,
      nextSeq' = nextSeq,
      normal' = normal,
      childHeld' = childHeld,
      parentDwnHandled' = parentDwnHandled,
      delivered' = delivered,
      deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched,
      childUid' = childUid,
      childRestarts' = childRestarts,
      watchingChildUid' = watchingChildUid,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = watcherDwnBeforeParent,
      deliveredWhileLive' = deliveredWhileLive,
      staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn,
      missedFinishDwn' = missedFinishDwn,
      sentFinishDwn' = sentFinishDwn,
      owedTerminated' = owedTerminated,
      keepNotices,
    }
  }

  // Action 5: watchedActorTerminated + handleChildTerminated
  // (DeathWatch.scala:100-124, FaultHandling.scala:274-301).
  action deliverDWN(s: str): bool = deliverDwnWith(s, true)

  action deliverDwnWith(s: str, records: bool): bool = all {
    s.in(LiveInitCells),
    phase.get(s) != PhaseClosed,
    dwnSys != Set(),
    nondet d = oneOf(dwnSys)
    val dActor = d._2
    val dNp = d._3
    val dUid = d._4
    val wUid = if (dActor == "c") watchingChildUid.get(s) else 1
    val isWatching = watching.contains((s, dActor)) and (wUid == dUid)
    val enqueueTerminated = isWatching and phase.get(s) == PhaseOpen
    val isParentCleanup = s == "p" and dActor == "c" and dNp and dUid == childUid
    val term = (s, dActor, dUid, nextSeq)
    val termKey = (s, dActor, dUid)
    val addedNormal = if (enqueueTerminated) Set(term) else Set()
    val alreadyActiveSameUid = terminatedQueued.contains(termKey)
    all {
      d._1 == s,
      isEarliestSys(watchSys, dwnSys, s, d._5),
      watchSys' = watchSys,
      dwnSys' = dwnSys.exclude(Set(d)),
      watching' =
        if (isWatching) watching.exclude(Set((s, dActor)))
        else watching,
      normalMsgs' = normalMsgs.union(addedNormal),
      terminatedQueued' =
        if (enqueueTerminated and not(alreadyActiveSameUid))
          terminatedQueued.union(Set(termKey))
        else terminatedQueued,
      termDeliveryBudget' =
        if (enqueueTerminated and not(alreadyActiveSameUid))
          termDeliveryBudget.union(Set(termKey))
        else termDeliveryBudget,
      deliveredTermSeqs' = deliveredTermSeqs,
      nextSeq' = if (enqueueTerminated) nextSeq + 1 else nextSeq,
      normal' =
        if (records and enqueueTerminated) normal.set(s, normal.get(s) + 1)
        else normal,
      childHeld' = if (isParentCleanup) false else childHeld,
      parentDwnHandled' = if (isParentCleanup) true else parentDwnHandled,
      phase' = phase,
      watchedBy' = watchedBy,
      delivered' = delivered,
      deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched,
      childUid' = childUid,
      childRestarts' = childRestarts,
      watchingChildUid' =
        if (isWatching and dActor == "c") watchingChildUid.set(s, 0)
        else watchingChildUid,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = watcherDwnBeforeParent,
      deliveredWhileLive' = deliveredWhileLive,
      staleUidDelivered' =
        (staleUidDelivered or hasStaleUidEnqueued(addedNormal, watching, watchingChildUid)),
      spuriousTerminatedQueued' =
        (spuriousTerminatedQueued or hasSpuriousTerminatedEnqueued(addedNormal, watching, phase)),
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn,
      missedFinishDwn' = missedFinishDwn,
      sentFinishDwn' = sentFinishDwn,
      owedTerminated' = owedTerminated,
      unconfirmed' =
        if (records and enqueueTerminated and unconfirmed.contains(d._5)) unconfirmed.union(Set(nextSeq))
        else unconfirmed,
      deliveredConfirmed' = deliveredConfirmed,
      stopKeptWatching' = stopKeptWatching,
    }
  }

  // Action 6: receivedTerminated in ActorCell.invoke (DeathWatch.scala:82-95).
  // Delivers Terminated when the (watcher, watchee, uid) key is authorized in
  // terminatedQueued (matching Pekko's Map[ActorRef, Option[Any]] lookup); drops
  // unqueued or different-UID notices without touching newer-UID obligations.
  action receiveTerminated(s: str): bool = receiveTerminatedWith(s, false, true)

  action receiveTerminatedByNameFault(s: str): bool = receiveTerminatedWith(s, true, true)

  action receiveTerminatedWith(s: str, clearByName: bool, records: bool): bool = all {
    s.in(LiveInitCells),
    phase.get(s) == PhaseOpen,
    normalMsgs != Set(),
    nondet term = oneOf(normalMsgs)
    val a = term._2
    val u = term._3
    val termKey = (s, a, u)
    val queued = terminatedQueued.contains(termKey)
    val hasBudget = termDeliveryBudget.contains(termKey)
    val alreadyDelivered = deliveredTermSeqs.contains(term._4)
    val freed = not(childHeld) or u < uidOf(childUid, a)
    val deliveredLive = queued and phase.get(a) != PhaseClosed and not(u < uidOf(childUid, a))
    all {
      term._1 == s,
      normalMsgs.forall(o => o._1 != s or term._4 <= o._4),
      val nextNormalMsgs = normalMsgs.exclude(Set(term))
      all {
        normalMsgs' = nextNormalMsgs,
        nextSeq' = nextSeq,
        normal' = if (records) normal.set(s, if (normal.get(s) > 0) normal.get(s) - 1 else 0) else normal,
        terminatedQueued' =
          if (queued and clearByName) terminatedQueued.filter(m => m._1 != s or m._2 != a)
          else terminatedQueued.exclude(Set(termKey)),
        termDeliveryBudget' = if (queued) termDeliveryBudget.exclude(Set(termKey)) else termDeliveryBudget,
        deliveredTermSeqs' = deliveredTermSeqs,
      },
      delivered' = if (records and queued) delivered.append((s, a, freed, u)) else delivered,
      phase' = phase,
      watching' = watching,
      watchedBy' = watchedBy,
      watchSys' = watchSys,
      dwnSys' = dwnSys,
      childHeld' = childHeld,
      parentDwnHandled' = parentDwnHandled,
      deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched,
      childUid' = childUid,
      childRestarts' = childRestarts,
      watchingChildUid' = watchingChildUid,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' =
        (parentDeliveredBeforeChildFreed or (queued and s == "p" and a == "c" and not(freed))),
      watcherDwnBeforeParent' = watcherDwnBeforeParent,
      deliveredWhileLive' = (deliveredWhileLive or deliveredLive),
      staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = (unqueuedTerminatedDelivered or (queued and (not(hasBudget) or alreadyDelivered))),
      duplicateFinishDwn' = duplicateFinishDwn,
      missedFinishDwn' = missedFinishDwn,
      sentFinishDwn' = sentFinishDwn,
      owedTerminated' = if (queued) owedTerminated.exclude(Set(termKey)) else owedTerminated,
      unconfirmed' = unconfirmed,
      deliveredConfirmed' =
        if (records and queued) deliveredConfirmed.append(not(unconfirmed.contains(term._4)))
        else deliveredConfirmed,
      stopKeptWatching' = stopKeptWatching,
    }
  }

  // Action 7: T1 terminate + unwatchWatchedActors
  // (FaultHandling.scala:180-211, DeathWatch.scala:166-176).
  action beginStop(t: str): bool = all {
    phase.get(t) == PhaseOpen,
    beginStopWith(t, watchSys, false),
  }

  // #2410: the turn of the Terminate that askStop sent. "p" sends one to its child
  // (FaultHandling.scala:188), which beginStop leaves to a beginStop("c") at any
  // moment. An actor that is stopping already goes through the same steps again.
  action deliverStop(t: str): bool = all {
    watchSys != Set(),
    nondet msg = oneOf(watchSys)
    all {
      msg._1 == t,
      msg._2 == KindTerminate,
      isEarliestSys(watchSys, dwnSys, t, msg._4),
      beginStopWith(t, watchSys.exclude(Set(msg)), t == "p" and childHeld),
    }
  }

  action beginStopWith(t: str, sys: Set[WatchMsg], stopsChild: bool): bool = all {
    t.in(LiveInitCells),
    phase.get(t) != PhaseClosed,
    val unwatchMsgs = watching.filter(p => p._1 == t).map(p => mkUnwatch(p._2, t, nextSeq))
    val sent =
      if (stopsChild) unwatchMsgs.union(Set(("c", KindTerminate, "c", nextSeq + 1)))
      else unwatchMsgs
    val kept = watching.filter(p => p._1 != t)
    all {
      phase' = phase.set(t, PhaseStopping),
      watching' = kept,
      terminatedQueued' = terminatedQueued.filter(m => m._1 != t),
      termDeliveryBudget' = termDeliveryBudget.filter(m => m._1 != t),
      deliveredTermSeqs' = deliveredTermSeqs,
      watchSys' = sys.union(sent),
      dwnSys' = dwnSys,
      nextSeq' =
        if (stopsChild) nextSeq + 2
        else if (unwatchMsgs != Set()) nextSeq + 1
        else nextSeq,
      watchedBy' = watchedBy,
      normalMsgs' = normalMsgs,
      normal' = normal,
      childHeld' = childHeld,
      parentDwnHandled' = parentDwnHandled,
      delivered' = delivered,
      deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched,
      childUid' = childUid,
      childRestarts' = childRestarts,
      watchingChildUid' = watchingChildUid,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = watcherDwnBeforeParent,
      deliveredWhileLive' = deliveredWhileLive,
      staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn,
      missedFinishDwn' = missedFinishDwn,
      sentFinishDwn' = sentFinishDwn,
      owedTerminated' = owedTerminated.filter(p => p._1 != t),
      unconfirmed' = unconfirmed,
      deliveredConfirmed' = deliveredConfirmed,
      stopKeptWatching' = (stopKeptWatching or kept.exists(p => p._1 == t)),
    }
  }

  // Action 8: T3 close mailbox + T4 parent-first DWN + tellWatchersWeDied
  // (FaultHandling.scala:256-272, DeathWatch.scala:134-164), and the second
  // unwatchWatchedActors (FaultHandling.scala:268), which takes back what t was
  // asked to watch while it waited for its children (#2410).
  action finishStop(t: str): bool = finishStopWith(t, true)

  action finishStopKeepAskedWatchFault(t: str): bool = finishStopWith(t, false)

  action finishStopWith(t: str, unwatchesAgain: bool): bool = all {
    t.in(LiveInitCells),
    phase.get(t) == PhaseStopping,
    // Parent waits for its child to finish terminating before closing.
    (t == "p") implies not(childHeld),
    val watchers = watchedBy.filter(p => p._1 == t).map(p => p._2)
    val isChild = t == "c"
    val u = uidOf(childUid, t)
    val requiredFinishDwn =
      if (isChild) watchers.map(w => (w, t)).union(Set(("p", t)))
      else watchers.map(w => (w, t))
    val parent = mkDwn("p", t, true, u, nextSeq)
    val otherWatchers = if (isChild) watchers.exclude(Set("p")) else watchers
    val watcherSeq = if (isChild) nextSeq + 1 else nextSeq
    val watcherDwns = otherWatchers.map(w => mkDwn(w, t, false, u, watcherSeq))
    val dwnMsgs =
      if (isChild) watcherDwns.union(Set(parent)) else watcherDwns
    val sentBatch = dwnMsgs.map(m => (m._1, m._2))
    // The watcher set yields one DWN per recipient. Only the separately
    // added parent DWN can duplicate a recipient within this batch.
    val hasDupInBatch = isChild and watcherDwns.exists(m => m._1 == parent._1)
    val hasDupAcross = sentBatch.intersect(sentFinishDwn) != Set()
    val newlyOwed =
      watching
        .filter(p =>
          p._2 == t
            and phase.get(p._1) == PhaseOpen
            and (not(isChild) or watchingChildUid.get(p._1) == childUid)
        )
        .map(p => (p._1, p._2, u))
    val toldSeq =
      if (isChild) nextSeq + 2
      else if (dwnMsgs != Set()) nextSeq + 1
      else nextSeq
    val asked = if (unwatchesAgain) watching.filter(p => p._1 == t) else Set()
    all {
      phase' = phase.set(t, PhaseClosed),
      watchedBy' = watchedBy.filter(p => p._1 != t),
      watchSys' = watchSys.union(asked.map(p => mkUnwatch(p._2, t, toldSeq))),
      dwnSys' = dwnSys.union(dwnMsgs),
      nextSeq' = if (asked != Set()) toldSeq + 1 else toldSeq,
      watching' = if (unwatchesAgain) watching.filter(p => p._1 != t) else watching,
      normalMsgs' = normalMsgs,
      terminatedQueued' = terminatedQueued,
      termDeliveryBudget' = termDeliveryBudget,
      deliveredTermSeqs' = deliveredTermSeqs,
      normal' = normal,
      childHeld' = childHeld,
      parentDwnHandled' = parentDwnHandled,
      delivered' = delivered,
      deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched,
      childUid' = childUid,
      childRestarts' = childRestarts,
      watchingChildUid' = watchingChildUid,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = (watcherDwnBeforeParent or hasWatcherDwnBeforeParent(t, watcherDwns, parent._5)),
      deliveredWhileLive' = deliveredWhileLive,
      staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = (duplicateFinishDwn or hasDupInBatch or hasDupAcross),
      missedFinishDwn' = (missedFinishDwn or not(requiredFinishDwn.subseteq(sentBatch))),
      sentFinishDwn' = sentFinishDwn.union(sentBatch),
      owedTerminated' = owedTerminated.union(newlyOwed),
      keepNotices,
    }
  }

  // Action 9: Closed-mailbox and deadLetters system-message routing
  // (ActorRef.scala:643-728, Executor::route_closed_system_message).
  action routeClosed(t: str): bool = routeClosedWith(t, false, true, true)

  action routeDeadLettersWatchAnswerFault: bool = routeClosedWith("d", true, true, true)

  // The dead letters confirm that the watched actor existed.
  action routeClosedConfirmsFault(t: str): bool = routeClosedWith(t, false, false, true)

  // The oldest message is a request: a Watch gets an answer, an Unwatch none.
  action answerClosedRequest(t: str, answerDeadLetters: bool, unconfirms: bool, records: bool): bool = all {
    watchSys != Set(),
    nondet msg = oneOf(watchSys)
    // #2410: a Watch asked of a closed watcher names it as the watcher.
    val asked = msg._2 == KindAskedWatch
    val isWatch = msg._2 == KindWatch or asked
    val watcher = if (asked) t else msg._3
    val watchee = if (asked) msg._3 else t
    val isDeadLettersWatch = isWatch and watchee == "d"
    val shouldAnswer = isWatch and watchee != "d" and watcher != "d"
    val answers = shouldAnswer or (isDeadLettersWatch and answerDeadLetters)
    val u = uidOf(childUid, watchee)
    val addedDwn =
      if (answers) Set(mkDwn(watcher, watchee, false, u, nextSeq))
      else Set()
    val emittedEv = EvNone
    all {
      msg._1 == t,
      isEarliestSys(watchSys, dwnSys, t, msg._4),
      watchSys' = watchSys.exclude(Set(msg)),
      dwnSys' = dwnSys.union(addedDwn),
      nextSeq' = if (answers) nextSeq + 1 else nextSeq,
      deadLetters' = appendDeadEvent(deadLetters, emittedEv),
      badClosedWatch' = (badClosedWatch
        or isMissingClosedWatchDwn(shouldAnswer, watcher, watchee, u, addedDwn)
        or (answers and not(unconfirms))
        or (isDeadLettersWatch and addedDwn != Set())),
      badDeadWatch' = (badDeadWatch or isBadDeadWatch(emittedEv)),
      badDeadUnwatch' = (badDeadUnwatch or isBadDeadUnwatch(emittedEv)),
      badDeadDwn' = (badDeadDwn or isBadDeadDwn(emittedEv)),
      unconfirmed' =
        if (records and answers and unconfirms) unconfirmed.union(Set(nextSeq))
        else unconfirmed,
    }
  }

  // The oldest message is a notice: it is published as a suppressed dead letter.
  action suppressClosedNotice(t: str, records: bool): bool = all {
    dwnSys != Set(),
    nondet d = oneOf(dwnSys)
    val emittedEv = EvSuppressedDwn
    all {
      d._1 == t,
      isEarliestSys(watchSys, dwnSys, t, d._5),
      watchSys' = watchSys,
      dwnSys' = dwnSys.exclude(Set(d)),
      nextSeq' = nextSeq,
      deadLetters' = if (records) appendDeadEvent(deadLetters, emittedEv) else deadLetters,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = (badDeadWatch or isBadDeadWatch(emittedEv)),
      badDeadUnwatch' = (badDeadUnwatch or isBadDeadUnwatch(emittedEv)),
      badDeadDwn' = (badDeadDwn or isBadDeadDwn(emittedEv)),
      unconfirmed' = unconfirmed,
    }
  }

  action routeClosedWith(t: str, answerDeadLetters: bool, unconfirms: bool, records: bool): bool = all {
    t.in(Actors),
    phase.get(t) == PhaseClosed,
    any {
      answerClosedRequest(t, answerDeadLetters, unconfirms, records),
      suppressClosedNotice(t, records),
    },
    normalMsgs' = normalMsgs,
    terminatedQueued' = terminatedQueued,
    termDeliveryBudget' = termDeliveryBudget,
    deliveredTermSeqs' = deliveredTermSeqs,
    normal' = normal,
    phase' = phase,
    watching' = watching,
    watchedBy' = watchedBy,
    childHeld' = childHeld,
    parentDwnHandled' = parentDwnHandled,
    delivered' = delivered,
    parentRestartUnwatched' = parentRestartUnwatched,
    childUid' = childUid,
    childRestarts' = childRestarts,
    watchingChildUid' = watchingChildUid,
    parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
    watcherDwnBeforeParent' = watcherDwnBeforeParent,
    deliveredWhileLive' = deliveredWhileLive,
    staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
    unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
    duplicateFinishDwn' = duplicateFinishDwn,
    missedFinishDwn' = missedFinishDwn,
    sentFinishDwn' = sentFinishDwn,
    owedTerminated' = owedTerminated,
    deliveredConfirmed' = deliveredConfirmed,
    stopKeptWatching' = stopKeptWatching,
  }

  // Action 10: a restart of the parent "p" by its supervisor
  // (FaultHandling.scala:92-114 faultRecreate) runs the default preRestart
  // (Actor.scala:627-633): for each child, context.unwatch(child), then
  // context.stop(child). The child's stop is beginStop of the child.
  action restart(t: str): bool = all {
    t == "p",
    phase.get(t) == PhaseOpen,
    childHeld,
    phase.get("c") == PhaseOpen,
    val currentChild = (t, "c", childUid)
    val wasWatching = watching.contains((t, "c")) and watchingChildUid.get(t) == childUid
    val childUnwatches = watching.filter(p => p._1 == "c").map(p => mkUnwatch(p._2, "c", nextSeq))
    val parentUnwatch = if (wasWatching) Set(mkUnwatch("c", t, nextSeq)) else Set()
    val sentUnwatches = childUnwatches.union(parentUnwatch)
    all {
      phase' = phase.set("c", PhaseStopping),
      watching' = watching.filter(p => p._1 != "c" and (not(wasWatching) or p != (t, "c"))),
      terminatedQueued' = terminatedQueued.filter(m => m._1 != "c").exclude(Set(currentChild)),
      termDeliveryBudget' = termDeliveryBudget.filter(m => m._1 != "c").exclude(Set(currentChild)),
      deliveredTermSeqs' = deliveredTermSeqs,
      watchSys' = watchSys.union(sentUnwatches),
      dwnSys' = dwnSys,
      nextSeq' = if (sentUnwatches != Set()) nextSeq + 1 else nextSeq,
      parentRestartUnwatched' = true,
      watchedBy' = watchedBy,
      normalMsgs' = normalMsgs,
      normal' = normal,
      childHeld' = childHeld,
      parentDwnHandled' = parentDwnHandled,
      delivered' = delivered,
      deadLetters' = deadLetters,
      childUid' = childUid,
      childRestarts' = childRestarts,
      watchingChildUid' = if (wasWatching) watchingChildUid.set(t, 0) else watchingChildUid,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = watcherDwnBeforeParent,
      deliveredWhileLive' = deliveredWhileLive,
      staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn,
      missedFinishDwn' = missedFinishDwn,
      sentFinishDwn' = sentFinishDwn,
      owedTerminated' = owedTerminated.filter(p => p._1 != "c").exclude(Set(currentChild)),
      keepNotices,
    }
  }

  // Action 11: #1542 (UidClashTest.scala:67-80): after old child "c" has
  // terminated and freed its name in "p", "p" can create "c" with a new UID.
  // Terminated entries for the old "c" can still be in other actors' mailboxes.
  action recreateChild: bool = all {
    phase.get("p") == PhaseOpen,
    phase.get("c") == PhaseClosed,
    not(childHeld),
    childUid == 1,
    // A request from outside names an ActorRef, and the model has no UID in it.
    watchSys.forall(m => m._1 != "c" and (m._2 < KindAskedWatch or m._3 != "c")),
    dwnSys.forall(m => m._1 != "c"),
    phase' = phase.set("c", PhaseOpen),
    childUid' = 2,
    childRestarts' = 0,
    childHeld' = true,
    parentDwnHandled' = false,
    watchedBy' = watchedBy.filter(p => p._1 != "c"),
    parentRestartUnwatched' = false,
    watching' = watching,
    watchSys' = watchSys,
    dwnSys' = dwnSys,
    nextSeq' = nextSeq,
    normalMsgs' = normalMsgs.filter(m => m._1 != "c"),
    terminatedQueued' = terminatedQueued.filter(m => m._1 != "c"),
    termDeliveryBudget' = termDeliveryBudget.filter(m => m._1 != "c"),
    deliveredTermSeqs' = deliveredTermSeqs,
    normal' = normal.set("c", 0),
    delivered' = delivered,
    deadLetters' = deadLetters,
    watchingChildUid' = watchingChildUid,
    badClosedWatch' = badClosedWatch,
    badDeadWatch' = badDeadWatch,
    badDeadUnwatch' = badDeadUnwatch,
    badDeadDwn' = badDeadDwn,
    parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
    watcherDwnBeforeParent' = watcherDwnBeforeParent,
    deliveredWhileLive' = deliveredWhileLive,
    staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
    unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
    duplicateFinishDwn' = duplicateFinishDwn,
    missedFinishDwn' = missedFinishDwn,
    sentFinishDwn' = sentFinishDwn.filter(e => e._2 != "c"),
    owedTerminated' = owedTerminated,
    keepNotices,
  }

  // DeathWatchSpec.scala:194-213. The one-for-one retry budget belongs to the
  // child ActorRef. An accepted restart leaves its watch relations intact.
  action failChild: bool = all {
    phase.get("p") == PhaseOpen,
    if (childRestarts < MaxChildRestarts) restartChildWith(false) else beginStop("c"),
  }

  action restartChildNotifiesFault: bool = restartChildWith(true)

  action restartChildWith(notifies: bool): bool = all {
    phase.get("p") == PhaseOpen,
    phase.get("c") == PhaseOpen,
    childRestarts < MaxChildRestarts,
    val notices =
      if (notifies)
        watchedBy.filter(p => p._1 == "c").map(p => mkDwn(p._2, "c", false, childUid, nextSeq))
      else Set()
    all {
      dwnSys' = dwnSys.union(notices),
      nextSeq' = if (notices != Set()) nextSeq + 1 else nextSeq,
      childRestarts' = childRestarts + 1,
      phase' = phase,
      watching' = watching,
      watchedBy' = watchedBy,
      watchSys' = watchSys,
      normalMsgs' = normalMsgs,
      terminatedQueued' = terminatedQueued,
      termDeliveryBudget' = termDeliveryBudget,
      deliveredTermSeqs' = deliveredTermSeqs,
      normal' = normal,
      childHeld' = childHeld,
      parentDwnHandled' = parentDwnHandled,
      delivered' = delivered,
      deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched,
      childUid' = childUid,
      watchingChildUid' = watchingChildUid,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = watcherDwnBeforeParent,
      deliveredWhileLive' = deliveredWhileLive,
      staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn,
      missedFinishDwn' = missedFinishDwn,
      sentFinishDwn' = sentFinishDwn,
      owedTerminated' = owedTerminated,
      keepNotices,
    }
  }

  // Action 12: Direct external DeathWatchNotification injection to an
  // unwatched live actor (DeathWatchSpec.scala:256-265, #1309, #1792).
  // Uses notifiesParent = false so it never interferes with parentDwnHandled.
  action injectExternalDWN(s: str, t: str): bool = all {
    s.in(LiveInitCells),
    t.in(Cells),
    s != t,
    phase.get(s) == PhaseOpen,
    phase.get(t) == PhaseClosed,
    not(watching.contains((s, t))),
    watchSys' = watchSys,
    dwnSys' = dwnSys.union(Set(mkDwn(s, t, false, uidOf(childUid, t), nextSeq))),
    nextSeq' = nextSeq + 1,
    phase' = phase,
    watching' = watching,
    watchedBy' = watchedBy,
    normalMsgs' = normalMsgs,
    terminatedQueued' = terminatedQueued,
    termDeliveryBudget' = termDeliveryBudget,
    deliveredTermSeqs' = deliveredTermSeqs,
    normal' = normal,
    childHeld' = childHeld,
    parentDwnHandled' = parentDwnHandled,
    delivered' = delivered,
    deadLetters' = deadLetters,
    parentRestartUnwatched' = parentRestartUnwatched,
    childUid' = childUid,
    childRestarts' = childRestarts,
    watchingChildUid' = watchingChildUid,
    badClosedWatch' = badClosedWatch,
    badDeadWatch' = badDeadWatch,
    badDeadUnwatch' = badDeadUnwatch,
    badDeadDwn' = badDeadDwn,
    parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
    watcherDwnBeforeParent' = watcherDwnBeforeParent,
    deliveredWhileLive' = deliveredWhileLive,
    staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
    unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
    duplicateFinishDwn' = duplicateFinishDwn,
    missedFinishDwn' = missedFinishDwn,
    sentFinishDwn' = sentFinishDwn,
    owedTerminated' = owedTerminated,
    keepNotices,
  }

  // --- Negative-control fault actions (excluded from step for Apalache, #1930) ---

  action watchSelfFault(s: str, t: str): bool = all {
    s.in(LiveInitCells),
    t.in(Actors),
    phase.get(s) == PhaseOpen,
    not(watching.contains((s, t))),
    watching' = watching.union(Set((s, t))),
    watchSys' = watchSys.union(Set(mkWatch(t, s, nextSeq))),
    dwnSys' = dwnSys,
    nextSeq' = nextSeq + 1,
    phase' = phase, watchedBy' = watchedBy,
    normalMsgs' = normalMsgs, terminatedQueued' = terminatedQueued,
    termDeliveryBudget' = termDeliveryBudget,
    deliveredTermSeqs' = deliveredTermSeqs,
    normal' = normal, childHeld' = childHeld,
    parentDwnHandled' = parentDwnHandled, delivered' = delivered,
    deadLetters' = deadLetters,
    parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
    childRestarts' = childRestarts,
    watchingChildUid' = watchingChildUid,
    badClosedWatch' = badClosedWatch,
    badDeadWatch' = badDeadWatch,
    badDeadUnwatch' = badDeadUnwatch,
    badDeadDwn' = badDeadDwn,
    parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
    watcherDwnBeforeParent' = watcherDwnBeforeParent,
    deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
    unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
    duplicateFinishDwn' = duplicateFinishDwn,
    missedFinishDwn' = missedFinishDwn, sentFinishDwn' = sentFinishDwn,
    owedTerminated' = owedTerminated,
    keepNotices,
  }

  action watchForeignClosedFault(s: str, t: str): bool = all {
    s.in(LiveInitCells),
    t.in(Actors),
    phase.get(s) == PhaseOpen,
    s != t,
    not(sameSystem(s, t)),
    not(watching.contains((s, t))),
    watching' = watching.union(Set((s, t))),
    watchSys' = watchSys,
    dwnSys' = dwnSys.union(Set(mkDwn(s, t, false, uidOf(childUid, t), nextSeq))),
    nextSeq' = nextSeq + 1,
    phase' = phase, watchedBy' = watchedBy,
    normalMsgs' = normalMsgs, terminatedQueued' = terminatedQueued,
    termDeliveryBudget' = termDeliveryBudget,
    deliveredTermSeqs' = deliveredTermSeqs,
    normal' = normal, childHeld' = childHeld,
    parentDwnHandled' = parentDwnHandled, delivered' = delivered,
    deadLetters' = deadLetters,
    parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
    childRestarts' = childRestarts,
    watchingChildUid' = watchingChildUid,
    badClosedWatch' = badClosedWatch,
    badDeadWatch' = badDeadWatch,
    badDeadUnwatch' = badDeadUnwatch,
    badDeadDwn' = badDeadDwn,
    parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
    watcherDwnBeforeParent' = watcherDwnBeforeParent,
    deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
    unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
    duplicateFinishDwn' = duplicateFinishDwn,
    missedFinishDwn' = missedFinishDwn, sentFinishDwn' = sentFinishDwn,
    owedTerminated' = owedTerminated,
    keepNotices,
  }

  action beginStopKeepWatchingFault(t: str): bool = all {
    t.in(LiveInitCells),
    phase.get(t) == PhaseOpen,
    phase' = phase.set(t, PhaseStopping),
    watching' = watching, watchedBy' = watchedBy,
    watchSys' = watchSys, dwnSys' = dwnSys, nextSeq' = nextSeq, normalMsgs' = normalMsgs,
    terminatedQueued' = terminatedQueued, termDeliveryBudget' = termDeliveryBudget,
    deliveredTermSeqs' = deliveredTermSeqs, normal' = normal,
    childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
    delivered' = delivered, deadLetters' = deadLetters,
    parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
    childRestarts' = childRestarts,
    watchingChildUid' = watchingChildUid,
    badClosedWatch' = badClosedWatch,
    badDeadWatch' = badDeadWatch,
    badDeadUnwatch' = badDeadUnwatch,
    badDeadDwn' = badDeadDwn,
    parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
    watcherDwnBeforeParent' = watcherDwnBeforeParent,
    deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
    spuriousTerminatedQueued' = spuriousTerminatedQueued,
    unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
    duplicateFinishDwn' = duplicateFinishDwn,
    missedFinishDwn' = missedFinishDwn, sentFinishDwn' = sentFinishDwn,
    owedTerminated' = owedTerminated,
    unconfirmed' = unconfirmed, deliveredConfirmed' = deliveredConfirmed,
    stopKeptWatching' = (stopKeptWatching or watching.exists(p => p._1 == t)),
  }

  action finishStopWatchersBeforeParentFault(t: str): bool = all {
    t == "c",
    phase.get(t) == PhaseStopping,
    val watchers = watchedBy.filter(p => p._1 == t).map(p => p._2)
    val u = uidOf(childUid, t)
    val requiredFinishDwn = watchers.map(w => (w, t)).union(Set(("p", t)))
    // Sends watcher DWN (notifiesParent=false, seq=nextSeq) BEFORE parent DWN (notifiesParent=true, seq=nextSeq+1).
    val dwnMsgs =
      watchers.map(w => mkDwn(w, t, false, u, nextSeq))
        .union(Set(mkDwn("p", t, true, u, nextSeq + 1)))
    val nextDwnSys = dwnSys.union(dwnMsgs)
    val emittedDwn = nextDwnSys.exclude(dwnSys).filter(m => m._2 == t)
    val sentBatch = emittedDwn.map(m => (m._1, m._2))
    val hasDupInBatch =
      emittedDwn.exists(m1 => emittedDwn.exists(m2 => m1 != m2 and m1._1 == m2._1 and m1._2 == m2._2))
    val hasDupAcross =
      emittedDwn.exists(m => sentFinishDwn.contains((m._1, m._2)))
    all {
      phase' = phase.set(t, PhaseClosed),
      watchedBy' = watchedBy.filter(p => p._1 != t),
      watchSys' = watchSys,
      dwnSys' = nextDwnSys,
      nextSeq' = nextSeq + 2,
      watching' = watching,
      normalMsgs' = normalMsgs, terminatedQueued' = terminatedQueued,
      termDeliveryBudget' = termDeliveryBudget, deliveredTermSeqs' = deliveredTermSeqs, normal' = normal,
      childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
      delivered' = delivered, deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
      childRestarts' = childRestarts,
      watchingChildUid' = watchingChildUid,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = (watcherDwnBeforeParent or hasWatcherDwnBeforeParent(t, emittedDwn, nextSeq + 1)),
      deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = (duplicateFinishDwn or hasDupInBatch or hasDupAcross),
      missedFinishDwn' = (missedFinishDwn or not(requiredFinishDwn.subseteq(sentBatch))),
      sentFinishDwn' = sentFinishDwn.union(sentBatch),
      owedTerminated' = owedTerminated,
      keepNotices,
    }
  }

  action finishStopDoubleDwnFault(t: str): bool = all {
    t == "c",
    phase.get(t) == PhaseStopping,
    val watchers = watchedBy.filter(p => p._1 == t).map(p => p._2)
    val u = uidOf(childUid, t)
    val requiredFinishDwn = watchers.map(w => (w, t)).union(Set(("p", t)))
    val dwnMsgs =
      Set(mkDwn("p", t, true, u, nextSeq))
        .union(watchers.map(w => mkDwn(w, t, false, u, nextSeq + 1)))
    val nextDwnSys = dwnSys.union(dwnMsgs)
    val emittedDwn = nextDwnSys.exclude(dwnSys).filter(m => m._2 == t)
    val sentBatch = emittedDwn.map(m => (m._1, m._2))
    val hasDupInBatch =
      emittedDwn.exists(m1 => emittedDwn.exists(m2 => m1 != m2 and m1._1 == m2._1 and m1._2 == m2._2))
    val hasDupAcross =
      emittedDwn.exists(m => sentFinishDwn.contains((m._1, m._2)))
    all {
      phase' = phase.set(t, PhaseClosed),
      watchedBy' = watchedBy.filter(p => p._1 != t),
      watchSys' = watchSys,
      dwnSys' = nextDwnSys,
      nextSeq' = nextSeq + 2,
      watching' = watching,
      normalMsgs' = normalMsgs, terminatedQueued' = terminatedQueued,
      termDeliveryBudget' = termDeliveryBudget, deliveredTermSeqs' = deliveredTermSeqs, normal' = normal,
      childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
      delivered' = delivered, deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
      childRestarts' = childRestarts,
      watchingChildUid' = watchingChildUid,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = (watcherDwnBeforeParent or hasWatcherDwnBeforeParent(t, emittedDwn, nextSeq)),
      deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = (duplicateFinishDwn or hasDupInBatch or hasDupAcross),
      missedFinishDwn' = (missedFinishDwn or not(requiredFinishDwn.subseteq(sentBatch))),
      sentFinishDwn' = sentFinishDwn.union(sentBatch),
      owedTerminated' = owedTerminated,
      keepNotices,
    }
  }

  action finishStopDropExternalWatchersFault(t: str): bool = all {
    t.in(LiveInitCells),
    phase.get(t) == PhaseStopping,
    val watchers = watchedBy.filter(p => p._1 == t).map(p => p._2)
    val isChild = t == "c"
    val u = uidOf(childUid, t)
    val requiredFinishDwn =
      if (isChild) watchers.map(w => (w, t)).union(Set(("p", t)))
      else watchers.map(w => (w, t))
    val dwnMsgs = if (isChild) Set(mkDwn("p", t, true, u, nextSeq)) else Set()
    val nextDwnSys = dwnSys.union(dwnMsgs)
    val emittedDwn = nextDwnSys.exclude(dwnSys).filter(m => m._2 == t)
    val sentBatch = emittedDwn.map(m => (m._1, m._2))
    val hasDupInBatch =
      emittedDwn.exists(m1 => emittedDwn.exists(m2 => m1 != m2 and m1._1 == m2._1 and m1._2 == m2._2))
    val hasDupAcross =
      emittedDwn.exists(m => sentFinishDwn.contains((m._1, m._2)))
    all {
      phase' = phase.set(t, PhaseClosed),
      watchedBy' = watchedBy.filter(p => p._1 != t),
      watchSys' = watchSys,
      dwnSys' = nextDwnSys,
      nextSeq' = if (dwnMsgs.size() > 0) nextSeq + 1 else nextSeq,
      watching' = watching,
      normalMsgs' = normalMsgs, terminatedQueued' = terminatedQueued,
      termDeliveryBudget' = termDeliveryBudget, deliveredTermSeqs' = deliveredTermSeqs, normal' = normal,
      childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
      delivered' = delivered, deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
      childRestarts' = childRestarts,
      watchingChildUid' = watchingChildUid,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = (watcherDwnBeforeParent or hasWatcherDwnBeforeParent(t, emittedDwn, nextSeq)),
      deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = (duplicateFinishDwn or hasDupInBatch or hasDupAcross),
      missedFinishDwn' = (missedFinishDwn or not(requiredFinishDwn.subseteq(sentBatch))),
      sentFinishDwn' = sentFinishDwn.union(sentBatch),
      owedTerminated' = owedTerminated,
      keepNotices,
    }
  }

  action routeClosedNoAnswerFault(t: str): bool = all {
    t.in(Actors),
    phase.get(t) == PhaseClosed,
    watchSys != Set(),
    nondet msg = oneOf(watchSys)
    val shouldAnswer = t != "d" and msg._3 != "d"
    val u = uidOf(childUid, t)
    val nextDwnSys = dwnSys
    val emittedDwn = nextDwnSys.exclude(dwnSys)
    all {
      msg._1 == t,
      msg._2 == KindWatch,
      isEarliestSys(watchSys, dwnSys, t, msg._4),
      watchSys' = watchSys.exclude(Set(msg)),
      dwnSys' = nextDwnSys,
      nextSeq' = nextSeq,
      badClosedWatch' = (badClosedWatch or isMissingClosedWatchDwn(shouldAnswer, msg._3, t, u, emittedDwn)),
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      phase' = phase, watching' = watching, watchedBy' = watchedBy,
      normalMsgs' = normalMsgs, terminatedQueued' = terminatedQueued,
      termDeliveryBudget' = termDeliveryBudget, deliveredTermSeqs' = deliveredTermSeqs, normal' = normal,
      childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
      delivered' = delivered, deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
      childRestarts' = childRestarts,
      watchingChildUid' = watchingChildUid,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = watcherDwnBeforeParent,
      deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn,
      missedFinishDwn' = missedFinishDwn, sentFinishDwn' = sentFinishDwn,
      owedTerminated' = owedTerminated,
      keepNotices,
    }
  }

  action routeClosedAsNormalFault(t: str): bool = all {
    t.in(Actors),
    phase.get(t) == PhaseClosed,
    watchSys != Set(),
    nondet msg = oneOf(watchSys)
    val shouldAnswer = t != "d" and msg._3 != "d"
    val u = uidOf(childUid, t)
    val nextDwnSys = dwnSys
    val emittedDwn = nextDwnSys.exclude(dwnSys)
    all {
      msg._1 == t,
      msg._2 == KindWatch,
      isEarliestSys(watchSys, dwnSys, t, msg._4),
      watchSys' = watchSys.exclude(Set(msg)),
      dwnSys' = nextDwnSys,
      nextSeq' = nextSeq + 1,
      normalMsgs' = normalMsgs.union(Set((msg._3, t, u, nextSeq))),
      terminatedQueued' = terminatedQueued, termDeliveryBudget' = termDeliveryBudget,
      deliveredTermSeqs' = deliveredTermSeqs,
      normal' = normal.set(msg._3, normal.get(msg._3) + 1),
      badClosedWatch' = (badClosedWatch or isMissingClosedWatchDwn(shouldAnswer, msg._3, t, u, emittedDwn)),
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      phase' = phase, watching' = watching, watchedBy' = watchedBy,
      childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
      delivered' = delivered, deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
      childRestarts' = childRestarts,
      watchingChildUid' = watchingChildUid,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = watcherDwnBeforeParent,
      deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn,
      missedFinishDwn' = missedFinishDwn, sentFinishDwn' = sentFinishDwn,
      owedTerminated' = owedTerminated,
      keepNotices,
    }
  }

  // #2127: closed-mailbox Watch answers with a mismatched UID DWN;
  // isMissingClosedWatchDwn detects the mismatch from the emitted DWN set.
  action routeClosedWrongDwnFault(t: str): bool = all {
    t.in(Actors),
    phase.get(t) == PhaseClosed,
    watchSys != Set(),
    nondet msg = oneOf(watchSys)
    val shouldAnswer = t != "d" and msg._3 != "d"
    val u = uidOf(childUid, t)
    val addedDwn =
      if (shouldAnswer) Set(mkDwn(msg._3, t, false, u + 1, nextSeq))
      else Set()
    val nextDwnSys = dwnSys.union(addedDwn)
    val emittedDwn = nextDwnSys.exclude(dwnSys)
    all {
      msg._1 == t,
      msg._2 == KindWatch,
      isEarliestSys(watchSys, dwnSys, t, msg._4),
      watchSys' = watchSys.exclude(Set(msg)),
      dwnSys' = nextDwnSys,
      nextSeq' = if (shouldAnswer) nextSeq + 1 else nextSeq,
      badClosedWatch' = (badClosedWatch or isMissingClosedWatchDwn(shouldAnswer, msg._3, t, u, emittedDwn)),
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      phase' = phase, watching' = watching, watchedBy' = watchedBy,
      normalMsgs' = normalMsgs, terminatedQueued' = terminatedQueued,
      termDeliveryBudget' = termDeliveryBudget, deliveredTermSeqs' = deliveredTermSeqs, normal' = normal,
      childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
      delivered' = delivered, deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
      childRestarts' = childRestarts,
      watchingChildUid' = watchingChildUid,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = watcherDwnBeforeParent,
      deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn,
      missedFinishDwn' = missedFinishDwn, sentFinishDwn' = sentFinishDwn,
      owedTerminated' = owedTerminated,
      keepNotices,
    }
  }

  action routeClosedUnwatchPublishesFault(t: str): bool = all {
    t.in(Actors),
    phase.get(t) == PhaseClosed,
    watchSys != Set(),
    nondet msg = oneOf(watchSys)
    val emittedEv = EvDeadUnwatch
    all {
      msg._1 == t,
      msg._2 == KindUnwatch,
      isEarliestSys(watchSys, dwnSys, t, msg._4),
      watchSys' = watchSys.exclude(Set(msg)),
      dwnSys' = dwnSys,
      nextSeq' = nextSeq,
      deadLetters' = appendDeadEvent(deadLetters, emittedEv),
      badDeadWatch' = (badDeadWatch or isBadDeadWatch(emittedEv)),
      badDeadUnwatch' = (badDeadUnwatch or isBadDeadUnwatch(emittedEv)),
      badDeadDwn' = (badDeadDwn or isBadDeadDwn(emittedEv)),
      phase' = phase, watching' = watching, watchedBy' = watchedBy,
      normalMsgs' = normalMsgs, terminatedQueued' = terminatedQueued,
      termDeliveryBudget' = termDeliveryBudget, deliveredTermSeqs' = deliveredTermSeqs, normal' = normal,
      childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
      delivered' = delivered, parentRestartUnwatched' = parentRestartUnwatched,
      childUid' = childUid, childRestarts' = childRestarts, watchingChildUid' = watchingChildUid,
      badClosedWatch' = badClosedWatch,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = watcherDwnBeforeParent,
      deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn,
      missedFinishDwn' = missedFinishDwn, sentFinishDwn' = sentFinishDwn,
      owedTerminated' = owedTerminated,
      keepNotices,
    }
  }

  action routeClosedDwnAsDeadLetterFault(t: str): bool = all {
    t.in(Actors),
    phase.get(t) == PhaseClosed,
    dwnSys != Set(),
    nondet d = oneOf(dwnSys)
    val emittedEv = EvDeadDwn
    all {
      d._1 == t,
      isEarliestSys(watchSys, dwnSys, t, d._5),
      watchSys' = watchSys,
      dwnSys' = dwnSys.exclude(Set(d)),
      nextSeq' = nextSeq,
      deadLetters' = appendDeadEvent(deadLetters, emittedEv),
      badDeadWatch' = (badDeadWatch or isBadDeadWatch(emittedEv)),
      badDeadUnwatch' = (badDeadUnwatch or isBadDeadUnwatch(emittedEv)),
      badDeadDwn' = (badDeadDwn or isBadDeadDwn(emittedEv)),
      phase' = phase, watching' = watching, watchedBy' = watchedBy,
      normalMsgs' = normalMsgs, terminatedQueued' = terminatedQueued,
      termDeliveryBudget' = termDeliveryBudget, deliveredTermSeqs' = deliveredTermSeqs, normal' = normal,
      childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
      delivered' = delivered, parentRestartUnwatched' = parentRestartUnwatched,
      childUid' = childUid, childRestarts' = childRestarts, watchingChildUid' = watchingChildUid,
      badClosedWatch' = badClosedWatch,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = watcherDwnBeforeParent,
      deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn,
      missedFinishDwn' = missedFinishDwn, sentFinishDwn' = sentFinishDwn,
      owedTerminated' = owedTerminated,
      keepNotices,
    }
  }

  action deliverDwnIgnoreIfNotWatchingFault(s: str): bool = all {
    s.in(LiveInitCells),
    phase.get(s) != PhaseClosed,
    dwnSys != Set(),
    nondet d = oneOf(dwnSys)
    val dActor = d._2
    val dNp = d._3
    val dUid = d._4
    val wUid = if (dActor == "c") watchingChildUid.get(s) else 1
    val isWatching = watching.contains((s, dActor)) and (wUid == dUid)
    val isParentCleanup = s == "p" and dActor == "c" and dNp and dUid == childUid
    all {
      d._1 == s,
      isEarliestSys(watchSys, dwnSys, s, d._5),
      watchSys' = watchSys,
      dwnSys' = dwnSys.exclude(Set(d)),
      nextSeq' = nextSeq,
      parentDwnHandled' = if (isParentCleanup) true else parentDwnHandled,
      childHeld' = if (isParentCleanup and isWatching) false else childHeld,
      phase' = phase, watching' = watching, watchedBy' = watchedBy,
      normalMsgs' = normalMsgs, terminatedQueued' = terminatedQueued,
      termDeliveryBudget' = termDeliveryBudget, deliveredTermSeqs' = deliveredTermSeqs, normal' = normal,
      delivered' = delivered, deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
      childRestarts' = childRestarts,
      watchingChildUid' = watchingChildUid,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = watcherDwnBeforeParent,
      deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn,
      missedFinishDwn' = missedFinishDwn, sentFinishDwn' = sentFinishDwn,
      owedTerminated' = owedTerminated,
      keepNotices,
    }
  }

  action deliverDwnIgnoreUidFault(s: str): bool = all {
    s.in(LiveInitCells),
    phase.get(s) != PhaseClosed,
    dwnSys != Set(),
    nondet d = oneOf(dwnSys)
    val dActor = d._2
    val dUid = d._4
    val isWatching = watching.contains((s, dActor))
    val enqueueTerminated = isWatching and phase.get(s) == PhaseOpen
    val term = (s, dActor, dUid, nextSeq)
    val termKey = (s, dActor, dUid)
    val addedNormal = if (enqueueTerminated) Set(term) else Set()
    all {
      d._1 == s,
      isEarliestSys(watchSys, dwnSys, s, d._5),
      watchSys' = watchSys,
      dwnSys' = dwnSys.exclude(Set(d)),
      nextSeq' = if (enqueueTerminated) nextSeq + 1 else nextSeq,
      watching' = if (isWatching) watching.exclude(Set((s, dActor))) else watching,
      normalMsgs' = normalMsgs.union(addedNormal),
      terminatedQueued' =
        if (enqueueTerminated) terminatedQueued.union(Set(termKey))
        else terminatedQueued,
      termDeliveryBudget' = termDeliveryBudget,
      deliveredTermSeqs' = deliveredTermSeqs,
      normal' = if (enqueueTerminated) normal.set(s, normal.get(s) + 1) else normal,
      watchingChildUid' = if (isWatching and dActor == "c") watchingChildUid.set(s, 0) else watchingChildUid,
      staleUidDelivered' =
        (staleUidDelivered or hasStaleUidEnqueued(addedNormal, watching, watchingChildUid)),
      spuriousTerminatedQueued' =
        (spuriousTerminatedQueued or hasSpuriousTerminatedEnqueued(addedNormal, watching, phase)),
      phase' = phase, watchedBy' = watchedBy, childHeld' = childHeld,
      parentDwnHandled' = parentDwnHandled, delivered' = delivered,
      deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
      childRestarts' = childRestarts,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = watcherDwnBeforeParent,
      deliveredWhileLive' = deliveredWhileLive,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn,
      missedFinishDwn' = missedFinishDwn, sentFinishDwn' = sentFinishDwn,
      owedTerminated' = owedTerminated,
      keepNotices,
    }
  }

  action deliverDwnWhenNotWatchingFault(s: str): bool = all {
    s.in(LiveInitCells),
    phase.get(s) == PhaseOpen,
    dwnSys != Set(),
    nondet d = oneOf(dwnSys)
    val dActor = d._2
    val dUid = d._4
    val term = (s, dActor, dUid, nextSeq)
    val termKey = (s, dActor, dUid)
    val addedNormal = Set(term)
    all {
      d._1 == s,
      isEarliestSys(watchSys, dwnSys, s, d._5),
      watchSys' = watchSys,
      dwnSys' = dwnSys.exclude(Set(d)),
      nextSeq' = nextSeq + 1,
      normalMsgs' = normalMsgs.union(addedNormal),
      terminatedQueued' = terminatedQueued.union(Set(termKey)),
      termDeliveryBudget' = termDeliveryBudget,
      deliveredTermSeqs' = deliveredTermSeqs,
      normal' = normal.set(s, normal.get(s) + 1),
      spuriousTerminatedQueued' =
        (spuriousTerminatedQueued or hasSpuriousTerminatedEnqueued(addedNormal, watching, phase)),
      staleUidDelivered' =
        (staleUidDelivered or hasStaleUidEnqueued(addedNormal, watching, watchingChildUid)),
      phase' = phase, watching' = watching, watchedBy' = watchedBy,
      childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
      delivered' = delivered, deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
      childRestarts' = childRestarts,
      watchingChildUid' = watchingChildUid, badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = watcherDwnBeforeParent,
      deliveredWhileLive' = deliveredWhileLive,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn,
      missedFinishDwn' = missedFinishDwn, sentFinishDwn' = sentFinishDwn,
      owedTerminated' = owedTerminated,
      keepNotices,
    }
  }

  // #1922 (EARS-DW-017): deliverDWN drops Terminated instead of enqueueing it.
  action deliverDwnDropTerminatedFault(s: str): bool = all {
    s.in(LiveInitCells),
    phase.get(s) != PhaseClosed,
    dwnSys != Set(),
    nondet d = oneOf(dwnSys)
    val dActor = d._2
    val dNp = d._3
    val dUid = d._4
    val wUid = if (dActor == "c") watchingChildUid.get(s) else 1
    val isWatching = watching.contains((s, dActor)) and (wUid == dUid)
    val isParentCleanup = s == "p" and dActor == "c" and dNp and dUid == childUid
    all {
      d._1 == s,
      isEarliestSys(watchSys, dwnSys, s, d._5),
      watchSys' = watchSys,
      dwnSys' = dwnSys.exclude(Set(d)),
      nextSeq' = nextSeq,
      watching' = if (isWatching) watching.exclude(Set((s, dActor))) else watching,
      watchingChildUid' = if (isWatching and dActor == "c") watchingChildUid.set(s, 0) else watchingChildUid,
      phase' = phase, watchedBy' = watchedBy,
      normalMsgs' = normalMsgs, terminatedQueued' = terminatedQueued,
      termDeliveryBudget' = termDeliveryBudget, deliveredTermSeqs' = deliveredTermSeqs, normal' = normal,
      childHeld' = if (isParentCleanup) false else childHeld,
      parentDwnHandled' = if (isParentCleanup) true else parentDwnHandled,
      delivered' = delivered,
      deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
      childRestarts' = childRestarts,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = watcherDwnBeforeParent,
      deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn,
      missedFinishDwn' = missedFinishDwn, sentFinishDwn' = sentFinishDwn,
      owedTerminated' = owedTerminated,
      keepNotices,
    }
  }

  action receiveTerminatedUnwatchedFault(s: str): bool = {
    val matching = normalMsgs.filter(m => m._1 == s)
    all {
      s.in(LiveInitCells),
      phase.get(s) == PhaseOpen,
      matching.size() > 0,
      nondet term = oneOf(matching)
      val a = term._2
      val u = term._3
      val termKey = (s, a, u)
      val inQueued = terminatedQueued.contains(termKey)
      val hasBudget = termDeliveryBudget.contains(termKey)
      val alreadyDelivered = deliveredTermSeqs.contains(term._4)
      val freed = not(childHeld) or u < uidOf(childUid, a)
      val nextDelivered = delivered.append((s, a, freed, u))
      val didDeliver = nextDelivered.length() > delivered.length()
      val nextNormalMsgs = normalMsgs.exclude(Set(term))
      all {
        matching.forall(o => term._4 <= o._4),
        normalMsgs' = nextNormalMsgs,
        terminatedQueued' = terminatedQueued.exclude(Set(termKey)),
        termDeliveryBudget' = termDeliveryBudget.exclude(Set(termKey)),
        deliveredTermSeqs' = if (didDeliver and nextNormalMsgs.contains(term)) deliveredTermSeqs.union(Set(term._4)) else deliveredTermSeqs,
        nextSeq' = nextSeq,
        normal' = normal.set(s, if (normal.get(s) > 0) normal.get(s) - 1 else 0),
        delivered' = nextDelivered,
        unqueuedTerminatedDelivered' = (unqueuedTerminatedDelivered or (didDeliver and (not(inQueued) or not(hasBudget) or alreadyDelivered))),
        owedTerminated' = if (didDeliver) owedTerminated.exclude(Set(termKey)) else owedTerminated,
        keepNotices,
        phase' = phase, watching' = watching, watchedBy' = watchedBy,
        watchSys' = watchSys, dwnSys' = dwnSys,
        childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
        deadLetters' = deadLetters,
        parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
        childRestarts' = childRestarts,
        watchingChildUid' = watchingChildUid,
        badClosedWatch' = badClosedWatch,
        badDeadWatch' = badDeadWatch,
        badDeadUnwatch' = badDeadUnwatch,
        badDeadDwn' = badDeadDwn,
        parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
        watcherDwnBeforeParent' = watcherDwnBeforeParent,
        deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
        spuriousTerminatedQueued' = spuriousTerminatedQueued,
        duplicateFinishDwn' = duplicateFinishDwn,
        missedFinishDwn' = missedFinishDwn, sentFinishDwn' = sentFinishDwn,
      }
    }
  }

  action restartKeepWatchFault(t: str): bool = all {
    t == "p",
    phase.get(t) == PhaseOpen,
    childHeld,
    phase.get("c") == PhaseOpen,
    val childUnwatches = watching.filter(p => p._1 == "c").map(p => mkUnwatch(p._2, "c", nextSeq))
    all {
      phase' = phase.set("c", PhaseStopping),
      watching' = watching.filter(p => p._1 != "c"),
      watchSys' = watchSys.union(childUnwatches),
      dwnSys' = dwnSys,
      nextSeq' = if (childUnwatches.size() > 0) nextSeq + 1 else nextSeq,
      parentRestartUnwatched' = true,
      watchedBy' = watchedBy, normalMsgs' = normalMsgs,
      terminatedQueued' = terminatedQueued.filter(m => m._1 != "c"),
      termDeliveryBudget' = termDeliveryBudget.filter(m => m._1 != "c"), deliveredTermSeqs' = deliveredTermSeqs, normal' = normal,
      childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
      delivered' = delivered, deadLetters' = deadLetters,
      childUid' = childUid, childRestarts' = childRestarts, watchingChildUid' = watchingChildUid,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = watcherDwnBeforeParent,
      deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn,
      missedFinishDwn' = missedFinishDwn, sentFinishDwn' = sentFinishDwn,
      owedTerminated' = owedTerminated.filter(p => p._1 != "c"),
      keepNotices,
    }
  }

  // #1922 (EARS-DW-017): deliverDWN updates terminatedQueued
  // without enqueueing the actual Terminated entry into normalMsgs.
  action deliverDwnOmitNormalMsgFault(s: str): bool = all {
    s.in(LiveInitCells),
    phase.get(s) != PhaseClosed,
    dwnSys != Set(),
    nondet d = oneOf(dwnSys)
    val dActor = d._2
    val dUid = d._4
    val wUid = if (dActor == "c") watchingChildUid.get(s) else 1
    val isWatching = watching.contains((s, dActor)) and (wUid == dUid)
    val enqueueTerminated = isWatching and phase.get(s) == PhaseOpen
    val termKey = (s, dActor, dUid)
    all {
      d._1 == s,
      isEarliestSys(watchSys, dwnSys, s, d._5),
      watchSys' = watchSys,
      dwnSys' = dwnSys.exclude(Set(d)),
      nextSeq' = if (enqueueTerminated) nextSeq + 1 else nextSeq,
      watching' = if (isWatching) watching.exclude(Set((s, dActor))) else watching,
      terminatedQueued' =
        if (enqueueTerminated) terminatedQueued.union(Set(termKey))
        else terminatedQueued,
      termDeliveryBudget' = termDeliveryBudget,
      deliveredTermSeqs' = deliveredTermSeqs,
      normalMsgs' = normalMsgs,
      normal' = normal,
      watchingChildUid' = if (isWatching and dActor == "c") watchingChildUid.set(s, 0) else watchingChildUid,
      phase' = phase, watchedBy' = watchedBy, childHeld' = childHeld,
      parentDwnHandled' = parentDwnHandled, delivered' = delivered,
      deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
      childRestarts' = childRestarts,
      badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch,
      badDeadUnwatch' = badDeadUnwatch,
      badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = watcherDwnBeforeParent,
      deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn,
      missedFinishDwn' = missedFinishDwn, sentFinishDwn' = sentFinishDwn,
      owedTerminated' = owedTerminated,
      keepNotices,
    }
  }

  // #1930: receiveTerminated delivers a queued Terminated while erroneously
  // leaving terminatedQueued/normalMsgs intact, allowing a second
  // delivery of the same entry even after a re-watch (caught by termDeliveryBudget).
  action receiveTerminatedKeepQueuedFault(s: str): bool = {
    val matching = normalMsgs.filter(m => m._1 == s)
    all {
      s.in(LiveInitCells),
      phase.get(s) == PhaseOpen,
      matching.size() > 0,
      nondet term = oneOf(matching)
      val a = term._2
      val u = term._3
      val termKey = (s, a, u)
      val queued = terminatedQueued.contains(termKey)
      val hasBudget = termDeliveryBudget.contains(termKey)
      val alreadyDelivered = deliveredTermSeqs.contains(term._4)
      val freed = not(childHeld) or u < uidOf(childUid, a)
      val nextDelivered =
        if (queued) delivered.append((s, a, freed, u))
        else delivered
      val didDeliver = nextDelivered.length() > delivered.length()
      val nextNormalMsgs = normalMsgs
      all {
        matching.forall(o => term._4 <= o._4),
        normalMsgs' = nextNormalMsgs,
        terminatedQueued' = terminatedQueued,
        termDeliveryBudget' = if (didDeliver) termDeliveryBudget.exclude(Set(termKey)) else termDeliveryBudget,
        deliveredTermSeqs' = if (didDeliver and nextNormalMsgs.contains(term)) deliveredTermSeqs.union(Set(term._4)) else deliveredTermSeqs,
        nextSeq' = nextSeq,
        normal' = normal,
        delivered' = nextDelivered,
        unqueuedTerminatedDelivered' = (unqueuedTerminatedDelivered or (didDeliver and (not(queued) or not(hasBudget) or alreadyDelivered))),
        owedTerminated' = owedTerminated,
        keepNotices,
        phase' = phase, watching' = watching, watchedBy' = watchedBy,
        watchSys' = watchSys, dwnSys' = dwnSys,
        childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
        deadLetters' = deadLetters,
        parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
        childRestarts' = childRestarts,
        watchingChildUid' = watchingChildUid,
        badClosedWatch' = badClosedWatch,
        badDeadWatch' = badDeadWatch,
        badDeadUnwatch' = badDeadUnwatch,
        badDeadDwn' = badDeadDwn,
        parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
        watcherDwnBeforeParent' = watcherDwnBeforeParent,
        deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
        spuriousTerminatedQueued' = spuriousTerminatedQueued,
        duplicateFinishDwn' = duplicateFinishDwn,
        missedFinishDwn' = missedFinishDwn, sentFinishDwn' = sentFinishDwn,
      }
    }
  }

  // #1922 (EARS-DW-017): receiveTerminated consumes normalMsgs, terminatedQueued,
  // and termDeliveryBudget while omitting the append to delivered; owedTerminated
  // stays unresolved because didDeliver is derived from nextDelivered.
  action receiveTerminatedOmitDeliverFault(s: str): bool = {
    val matching = normalMsgs.filter(m => m._1 == s)
    all {
      s.in(LiveInitCells),
      phase.get(s) == PhaseOpen,
      matching.size() > 0,
      nondet term = oneOf(matching)
      val a = term._2
      val u = term._3
      val termKey = (s, a, u)
      val queued = terminatedQueued.contains(termKey)
      val nextDelivered = delivered
      val didDeliver = nextDelivered.length() > delivered.length()
      all {
        matching.forall(o => term._4 <= o._4),
        normalMsgs' = normalMsgs.exclude(Set(term)),
        terminatedQueued' =
          if (queued) terminatedQueued.exclude(Set(termKey))
          else terminatedQueued,
        termDeliveryBudget' =
          if (queued) termDeliveryBudget.exclude(Set(termKey))
          else termDeliveryBudget,
        deliveredTermSeqs' = deliveredTermSeqs,
        nextSeq' = nextSeq,
        normal' = normal.set(s, if (normal.get(s) > 0) normal.get(s) - 1 else 0),
        delivered' = nextDelivered,
        owedTerminated' = if (didDeliver) owedTerminated.exclude(Set(termKey)) else owedTerminated,
        keepNotices,
        phase' = phase, watching' = watching, watchedBy' = watchedBy,
        watchSys' = watchSys, dwnSys' = dwnSys,
        childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
        deadLetters' = deadLetters,
        parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
        childRestarts' = childRestarts,
        watchingChildUid' = watchingChildUid,
        badClosedWatch' = badClosedWatch,
        badDeadWatch' = badDeadWatch,
        badDeadUnwatch' = badDeadUnwatch,
        badDeadDwn' = badDeadDwn,
        parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
        watcherDwnBeforeParent' = watcherDwnBeforeParent,
        deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
        spuriousTerminatedQueued' = spuriousTerminatedQueued,
        unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
        duplicateFinishDwn' = duplicateFinishDwn,
        missedFinishDwn' = missedFinishDwn, sentFinishDwn' = sentFinishDwn,
      }
    }
  }

  // Before #2410 the outside wrote both tables, ahead of the messages that wait
  // in the mailbox of the target. It sent the Watch only to a target that had
  // ended or that was in another actor system.
  action askWatchWritesTablesFault(s: str, t: str): bool = {
    val starts = not(watching.contains((s, t)))
    val writes = phase.get(t) != PhaseClosed and s != "o" and t != "o"
    val sent: Set[WatchMsg] = if (starts and not(writes)) Set(mkWatch(t, s, nextSeq)) else Set()
    all {
      phase.get(s) != PhaseClosed,
      s != t,
      watching' = watching.union(Set((s, t))),
      watchedBy' = if (starts and writes) watchedBy.union(Set((t, s))) else watchedBy,
      watchingChildUid' = if (t == "c") watchingChildUid.set(s, childUid) else watchingChildUid,
      watchSys' = watchSys.union(sent),
      nextSeq' = if (sent != Set()) nextSeq + 1 else nextSeq,
      dwnSys' = dwnSys, phase' = phase,
      normalMsgs' = normalMsgs, terminatedQueued' = terminatedQueued,
      termDeliveryBudget' = termDeliveryBudget,
      deliveredTermSeqs' = deliveredTermSeqs, normal' = normal,
      childHeld' = childHeld, parentDwnHandled' = parentDwnHandled,
      delivered' = delivered, deadLetters' = deadLetters,
      parentRestartUnwatched' = parentRestartUnwatched, childUid' = childUid,
      childRestarts' = childRestarts, badClosedWatch' = badClosedWatch,
      badDeadWatch' = badDeadWatch, badDeadUnwatch' = badDeadUnwatch, badDeadDwn' = badDeadDwn,
      parentDeliveredBeforeChildFreed' = parentDeliveredBeforeChildFreed,
      watcherDwnBeforeParent' = watcherDwnBeforeParent,
      deliveredWhileLive' = deliveredWhileLive, staleUidDelivered' = staleUidDelivered,
      spuriousTerminatedQueued' = spuriousTerminatedQueued,
      unqueuedTerminatedDelivered' = unqueuedTerminatedDelivered,
      duplicateFinishDwn' = duplicateFinishDwn, missedFinishDwn' = missedFinishDwn,
      sentFinishDwn' = sentFinishDwn, owedTerminated' = owedTerminated,
      keepNotices,
    }
  }

  // The actions of `step` leave the records of what was told as they are: delivered,
  // deliveredConfirmed, deadLetters, normal and unconfirmed. No invariant reads them,
  // and the model checker pays for each. The runs and the replays keep them.
  action step = any {
    nondet s = oneOf(StepLiveCells)
    nondet t = oneOf(StepActors)
    watch(s, t),
    nondet s = oneOf(StepLiveCells)
    nondet t = oneOf(StepActors)
    unwatch(s, t, uidOf(childUid, t)),
    nondet t = oneOf(StepLiveCells)
    deliverWatchRequest(t, Set(KindWatch, KindUnwatch)),
    nondet s = oneOf(StepLiveCells)
    deliverDwnWith(s, false),
    nondet s = oneOf(StepLiveCells)
    receiveTerminatedWith(s, false, false),
    nondet t = oneOf(StepLiveCells)
    beginStop(t),
    nondet t = oneOf(StepLiveCells)
    finishStop(t),
    nondet t = oneOf(StepActors)
    routeClosedWith(t, false, true, false),
    restart("p"),
    // failChild is exercised by the restart runs. A successful retry only
    // updates its retry count, and its exhausted branch is beginStop("c").
    recreateChild,
    nondet s = oneOf(StepLiveCells)
    nondet t = oneOf(StepCells)
    injectExternalDWN(s, t),
  }

  // `step` with the queued requests of the outside, for the simulator (#2410).
  action stepWithRequests = any {
    step,
    nondet s = oneOf(Cells)
    nondet t = oneOf(Actors)
    askWatch(s, t),
    nondet s = oneOf(Cells)
    nondet t = oneOf(Actors)
    askUnwatch(s, t),
    nondet t = oneOf(LiveInitCells)
    askStop(t),
    nondet s = oneOf(LiveInitCells)
    deliverAsked(s),
    nondet t = oneOf(LiveInitCells)
    deliverStop(t),
  }

  // --- 13 Invariants ---

  // 1. No actor ever includes itself in watching or watchedBy.
  val noSelfWatch = and {
    watching.forall(p => p._1 != p._2),
    watchedBy.forall(p => p._1 != p._2),
  }

  // 2. Watch to a closed mailbox (watchee != d && watcher != d) answers with
  //    system DWN(watchee, false, false), which does not confirm that the watchee
  //    existed (#2410), never drops, never bypasses to normal
  //    queue, and never becomes a DeadLetter. A Watch sent to deadLetters
  //    produces neither a DWN nor a DeadLetter.
  val closedWatchAnswered = and {
    not(badClosedWatch),
    not(badDeadWatch),
  }

  // 3. Unwatch to a closed mailbox produces neither DeadLetter nor SuppressedDeadLetter.
  val closedUnwatchSilent = not(badDeadUnwatch)

  // 4. DWN to a closed watcher produces only SuppressedDeadLetter, never DeadLetter.
  val dwnSuppressed = not(badDeadDwn)

  // 5. Terminated is only queued or delivered for pairs with an active
  //    (non-cancelled) watch cycle (unwatch/stop/restart cancel pending
  //    cycles; #1790, #1791, #1792, #1916).
  val noTerminatedWithoutWatch = and {
    not(spuriousTerminatedQueued),
    not(unqueuedTerminatedDelivered),
  }

  // 6. At most one termination notice per watch cycle and at most one
  //    finishStop DWN per (recipient, stoppedActor).
  val noDuplicateNotice = and {
    not(unqueuedTerminatedDelivered),
    not(duplicateFinishDwn),
  }

  // 7. When parent "p" receives Terminated for child "c", childHeld is already
  //    false (handleChildTerminated finished); once "p" handles "c"'s parent
  //    DWN, childHeld must be false even if "p" was not watching "c"; and
  //    finishStop("c") assigns parent DWN an earlier seq than external watchers
  //    (EARS-DW-007, #2127).
  val parentBeforeWatchers = and {
    not(parentDeliveredBeforeChildFreed),
    not(watcherDwnBeforeParent),
    parentDwnHandled implies not(childHeld),
  }

  // 8. An actor that begins to stop keeps neither watching nor terminatedQueued
  //    entries, and a closed actor has none. What it watches while it waits for
  //    its children to stop is taken back by finishStop (#2410).
  val stoppingWatcherUnwatches = and {
    not(stopKeptWatching),
    watching.forall(p => phase.get(p._1) != PhaseClosed),
    terminatedQueued.forall(m => phase.get(m._1) == PhaseOpen),
  }

  // 9. A Terminated is queued or delivered only for an actor that has
  //    stopped (or an older incarnation whose UID is strictly less than the
  //    current incarnation): a watch of a live cell of another system is not
  //    answered as from a closed target.
  val noticeOnlyAfterStop = and {
    terminatedQueued.forall(m =>
      phase.get(m._2) == PhaseClosed or (m._2 == "c" and m._3 < childUid)
    ),
    not(deliveredWhileLive),
  }

  // 10. After its preRestart, a parent neither watches the children it
  //     stopped nor has their Terminated queued, until it watches them again.
  val preRestartUnwatches =
    parentRestartUnwatched implies (
      watchingChildUid.get("p") != childUid and not(terminatedQueued.contains(("p", "c", childUid)))
    )

  // 11. #1542 (UidClashTest): a stale DWN carrying an older UID never matches
  //     a watch registered for a newer incarnation of the same path name.
  val noStaleUidTerminated = not(staleUidDelivered)

  // 12. Every watcher registered in watchedBy[t] at finishStop(t) (plus parent
  //     "p" for child "c") receives a finishStop DWN (DeathWatchSpec.scala:153-166,
  //     DeathWatch.scala:134-164, #1789 / #1166).
  val allWatchersNotifiedOnStop = not(missedFinishDwn)

  // 13. #1922 (EARS-DW-017, DeathWatchSpec.scala:134-142, DeathWatch.scala:100-120):
  //     If t stopped while w was watching t and w stayed Open without unwatching,
  //     then until w receives Terminated(t), the notification remains in flight
  //     (either awaiting deliverDWN via watching or awaiting receiveTerminated
  //     with both terminatedQueued and its matching entry in normalMsgs) and is
  //     never silently dropped.
  val stoppedWatcherReceivesTerminated =
    owedTerminated.forall(p =>
      (watching.contains((p._1, p._2)) and (p._2 != "c" or watchingChildUid.get(p._1) == p._3) and (
        watchSys.exists(m => m._1 == p._2 and m._2 == KindWatch and m._3 == p._1)
        or dwnSys.exists(d => d._1 == p._1 and d._2 == p._2 and d._4 == p._3)
      ))
        or (terminatedQueued.contains(p) and normalMsgs.exists(m => m._1 == p._1 and m._2 == p._2 and m._3 == p._3))
    )

  // Every promise but the last, which takes more than half of the time of the model
  // checker: quint-verify/death_watch.json has these, and death_watch_delivery.qnt has
  // the last.
  val allButDelivery = and {
    noSelfWatch,
    closedWatchAnswered,
    closedUnwatchSilent,
    dwnSuppressed,
    noTerminatedWithoutWatch,
    noDuplicateNotice,
    parentBeforeWatchers,
    stoppingWatcherUnwatches,
    noticeOnlyAfterStop,
    preRestartUnwatches,
    noStaleUidTerminated,
    allWatchersNotifiedOnStop,
  }

  val invariant = and {
    allButDelivery,
    stoppedWatcherReceivesTerminated,
  }
}

// The runs live apart from the model so that death_watch_delivery.qnt can import the model
// without its runs.
module death_watch {
  import death_watch_model.*

  // --- Condition (b): Positive Witnesses ---

  // Witness 1: Watching an already-closed mailbox ("x") goes through
  // routeClosed -> DWN(false, false) -> deliverDWN -> receiveTerminated.
  run closedWatchWitnessTest =
    init
      .then(watch("w", "x"))
      .expect(invariant and watching.contains(("w", "x")))
      .then(routeClosed("x"))
      .expect(invariant and watchSys == Set() and dwnSys == Set(mkDwn("w", "x", false, 1, 1)))
      .then(deliverDWN("w"))
      .expect(invariant and not(watching.contains(("w", "x"))) and terminatedQueued.contains(("w", "x", 1)))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        delivered == List(("w", "x", false, 1)),
        deadLetters == List(),
      })

  // Witness 2: T4 parent-as-watcher + external watcher scenario.
  // Parent receives Terminated("c") with childHeld == false, no duplicate DWN.
  run parentT4WitnessTest =
    init
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .expect(invariant and watchSys == Set() and dwnSys.map(m => (m._1, m._2, m._3, m._4)) == Set(("p", "c", true, 1), ("w", "c", false, 1)))
      .then(deliverDWN("p"))
      .expect(invariant and not(childHeld) and terminatedQueued.contains(("p", "c", 1)))
      .then(receiveTerminated("p"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        not(childHeld),
        delivered == List(("p", "c", true, 1), ("w", "c", true, 1)),
        deadLetters == List(),
      })

  // Witness 3: Parent NOT watching child still clears childHeld on parent DWN.
  run parentNotWatchingWitnessTest =
    init
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .expect(and {
        invariant,
        parentDwnHandled,
        not(childHeld),
        normal.get("p") == 0,
      })

  // Witness 5: "w" watches "o", a cell of another actor system, and gets
  // its Terminated only after "o" has stopped (#449).
  run crossSystemWatchWitnessTest =
    init
      .then(watch("w", "o"))
      .then(deliverWatch("o"))
      .expect(invariant and watchedBy == Set(("o", "w")) and delivered == List())
      .then(beginStop("o"))
      .then(finishStop("o"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        delivered == List(("w", "o", false, 1)),
        watching == Set(),
        deadLetters == List(),
      })

  // Witness 6: "p" watches its child "c" and restarts. Its preRestart
  // unwatches "c" before it stops it, so the restarted "p" gets no
  // Terminated for "c" (#400).
  run preRestartWitnessTest =
    init
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(restart("p"))
      .expect(invariant and not(watching.contains(("p", "c"))) and watchSys == Set(mkUnwatch("c", "p", 1)) and dwnSys == Set())
      .then(deliverUnwatch("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .expect(and {
        invariant,
        not(childHeld),
        phase.get("c") == PhaseClosed,
        normal.get("p") == 0,
        delivered == List(),
      })

  // Witness 4: Watch, unwatch, stop, and closed-mailbox routing.
  run allActionsWitnessTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(unwatch("w", "c", 1))
      .then(deliverUnwatch("c"))
      .expect(invariant and watchedBy == Set())
      .then(watch("w", "d"))
      .then(routeClosed("d"))
      .expect(invariant and watchSys == Set() and dwnSys == Set() and deadLetters == List())
      .then(unwatch("w", "d", 1))
      .then(routeClosed("d"))
      .expect(invariant and deadLetters == List())
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(unwatch("w", "x", 1))
      .then(receiveTerminated("w"))
      .expect(invariant and delivered == List())
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(beginStop("w"))
      .then(finishStop("w"))
      .then(routeClosed("w"))
      .expect(invariant and deadLetters == List(EvSuppressedDwn))
      .then(deliverDWN("p"))
      .then(receiveTerminated("p"))
      .then(beginStop("p"))
      .then(finishStop("p"))
      .expect(and {
        invariant,
        phase.get("p") == PhaseClosed,
        phase.get("c") == PhaseClosed,
        phase.get("w") == PhaseClosed,
        delivered == List(("p", "c", true, 1)),
        deadLetters == List(EvSuppressedDwn),
      })

  // --- Condition (a): Negative-Control Fault Modes ---

  // 1. NoClosedWatchAnswer: closed mailbox drops Watch without sending DWN.
  run noClosedWatchAnswerTest =
    init
      .then(watch("w", "x"))
      .then(routeClosedNoAnswerFault("x"))
      .expect(not(closedWatchAnswered) and not(invariant))

  // 2. ClosedWatchAsNormal: closed mailbox pushes Terminated directly to normal queue.
  run closedWatchAsNormalTest =
    init
      .then(watch("w", "x"))
      .then(routeClosedAsNormalFault("x"))
      .expect(not(closedWatchAnswered) and not(invariant))

  // 3. KeepWatchingWhileStopping: beginStop fails to clear watching/terminatedQueued.
  run keepWatchingWhileStoppingTest =
    init
      .then(watch("w", "c"))
      .then(beginStopKeepWatchingFault("w"))
      .expect(not(stoppingWatcherUnwatches) and not(invariant))

  // 4. WatchersBeforeParent: parent receives watcher Terminated while childHeld is true
  //    even though the parent cleanup DWN (notifiesParent=true) is also queued behind it.
  run watchersBeforeParentTest =
    init
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStopWatchersBeforeParentFault("c"))
      .expect(and {
        dwnSys.exists(m => m._1 == "p" and not(m._3)),
        dwnSys.exists(m => m._1 == "p" and m._3),
      })
      .then(deliverDWN("p"))
      .then(receiveTerminated("p"))
      .expect(and {
        not(parentBeforeWatchers),
        not(invariant),
        childHeld,
        delivered == List(("p", "c", false, 1)),
      })

  // 5. DoubleDWN: finishStop sends DWN to parent twice (as parent and as watcher).
  run doubleDwnTest =
    init
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStopDoubleDwnFault("c"))
      .expect(not(noDuplicateNotice) and not(invariant))

  // 6. UnwatchPublishes: closed mailbox publishes DeadLetter for Unwatch.
  run unwatchPublishesTest =
    init
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(unwatch("w", "x", 1))
      .then(routeClosedUnwatchPublishesFault("x"))
      .expect(not(closedUnwatchSilent) and not(invariant))

  // 7. DWNAsDeadLetter: closed watcher publishes DWN as DeadLetter instead of SuppressedDeadLetter.
  run dwnAsDeadLetterTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(beginStop("w"))
      .then(finishStop("w"))
      .then(routeClosedDwnAsDeadLetterFault("w"))
      .expect(not(dwnSuppressed) and not(invariant))

  // 8. IgnoreDWNIfNotWatching: parent skips handleChildTerminated when not watching child.
  run ignoreDwnIfNotWatchingTest =
    init
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDwnIgnoreIfNotWatchingFault("p"))
      .expect(not(parentBeforeWatchers) and not(invariant))

  // 9. SelfWatch: actor registers itself in watching/watchedBy.
  run selfWatchTest =
    init
      .then(watchSelfFault("w", "w"))
      .expect(not(noSelfWatch) and not(invariant))

  // 10. ForeignWatchAnsweredAsClosed: before #449, a Watch for a cell of
  //     another system is answered as from a closed target, and "w" gets the
  //     Terminated of "o" while "o" is alive.
  run foreignWatchAnsweredAsClosedTest =
    init
      .then(watchForeignClosedFault("w", "o"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        not(noticeOnlyAfterStop),
        not(invariant),
        phase.get("o") == PhaseOpen,
        delivered == List(("w", "o", false, 1)),
      })

  // 11. PreRestartKeepsWatch: before #400, preRestart stops "c" while "p"
  //     still watches it, and the restarted "p" gets the Terminated of "c".
  run preRestartKeepsWatchTest =
    init
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(restartKeepWatchFault("p"))
      .expect(not(preRestartUnwatches) and not(invariant))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(receiveTerminated("p"))
      .expect(and {
        not(childHeld),
        delivered == List(("p", "c", true, 1)),
      })

  // Witness 7 (#1542, UidClashTest.scala:67-80).
  run uidClashPreRestartWitnessTest =
    init
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(restart("p"))
      .then(deliverUnwatch("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(recreateChild)
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(unwatch("w", "c", 1))
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(deliverDWN("w"))
      .expect(and {
        invariant,
        childUid == 2,
        phase.get("c") == PhaseOpen,
        watchingChildUid.get("p") == 2,
        watchingChildUid.get("w") == 2,
        normal.get("p") == 0,
        normal.get("w") == 0,
        delivered == List(),
      })

  // #1542 (UidClashTest.scala:104 "not arrive after restart").
  run uidClashRecreatedChildIsWatchedAfreshTest =
    init
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(restart("p"))
      .then(deliverUnwatch("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(recreateChild)
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .expect(and {
        invariant,
        childUid == 2,
        phase.get("c") == PhaseOpen,
        watching == Set(("p", "c")),
        watchingChildUid.get("p") == 2,
        childHeld,
        normal.get("p") == 0,
        delivered == List(),
      })

  // 12. IgnoreUidOnDWN (#1542, UidClashTest).
  run ignoreUidOnDwnTest =
    init
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(restart("p"))
      .then(deliverUnwatch("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(recreateChild)
      .then(unwatch("w", "c", 1))
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(deliverDwnIgnoreUidFault("w"))
      .expect(and {
        not(noStaleUidTerminated),
        not(invariant),
        staleUidDelivered,
        phase.get("c") == PhaseOpen,
        terminatedQueued.contains(("w", "c", 1)),
      })

  // Witness 8: Direct external DWN to a non-watching actor is ignored
  // (DeathWatchSpec.scala:256-265, #1309, #1792).
  run externalDwnIgnoredWhenNotWatchingTest =
    init
      .then(injectExternalDWN("w", "x"))
      .then(deliverDWN("w"))
      .expect(and {
        invariant,
        delivered == List(),
        normal.get("w") == 0,
        deadLetters == List(),
      })

  // Witness 9: Unwatching then re-watching delivers exactly one Terminated
  // after the watchee stops (DeathWatchSpec.scala:168-192, #1790, #1791).
  run unwatchRewatchWitnessTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(unwatch("w", "c", 1))
      .then(deliverUnwatch("c"))
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        not(childHeld),
        delivered == List(("w", "c", true, 1)),
        deadLetters == List(),
      })

  // Witness 10: External watcher "w" receives Terminated("c") when "c" stops,
  // contrasting directly with dropExternalWatchersOnStopTest
  // (DeathWatchSpec.scala:153-166, #1789).
  run externalWatcherNotifiedOnStopTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        not(childHeld),
        delivered == List(("w", "c", true, 1)),
        deadLetters == List(),
      })

  // 13. DropExternalWatchersOnStop: finishStop omits external watchers (#1789 / #1166).
  run dropExternalWatchersOnStopTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStopDropExternalWatchersFault("c"))
      .expect(not(allWatchersNotifiedOnStop) and not(invariant))
      .then(deliverDWN("p"))
      .expect(and {
        not(allWatchersNotifiedOnStop),
        not(invariant),
        not(childHeld),
        delivered == List(),
      })
      .then(deliverDWN("w"))
      .fail()

  // 14. DeliverDwnWhenNotWatching after unwatch: delayed DWN after unwatch
  //     erroneously enqueues Terminated (#1790).
  run deliverDwnAfterUnwatchTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(unwatch("w", "c", 1))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDwnWhenNotWatchingFault("w"))
      .expect(not(noTerminatedWithoutWatch) and not(invariant))
      .then(receiveTerminated("w"))
      .expect(and {
        not(noTerminatedWithoutWatch),
        not(invariant),
        delivered == List(("w", "c", false, 1)),
      })

  // 15. ReceiveUnwatchedTerminated: receiveTerminated ignores terminatedQueued
  //     cancellation after unwatch (#1791 / #1118).
  run receiveUnwatchedTerminatedTest =
    init
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(unwatch("w", "x", 1))
      .then(receiveTerminatedUnwatchedFault("w"))
      .expect(and {
        not(noTerminatedWithoutWatch),
        not(invariant),
        delivered == List(("w", "x", false, 1)),
      })

  // 16. DeliverDwnWhenNotWatching on external DWN: direct DWN to a non-watching
  //     actor erroneously enqueues Terminated (#1792 / #1309).
  run externalDwnWhenNotWatchingTest =
    init
      .then(injectExternalDWN("w", "x"))
      .then(deliverDwnWhenNotWatchingFault("w"))
      .expect(not(noTerminatedWithoutWatch) and not(invariant))
      .then(receiveTerminated("w"))
      .expect(and {
        not(noTerminatedWithoutWatch),
        not(invariant),
        delivered == List(("w", "x", false, 1)),
      })

  // 17. ReceiveUnwatchedTerminated after two watch/deliverDWN cycles before
  //     unwatch (DeathWatch.scala:118-120).
  run receiveUnwatchedAfterDoubleWatchTest =
    init
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(unwatch("w", "x", 1))
      .then(receiveTerminatedUnwatchedFault("w"))
      .expect(and {
        not(noTerminatedWithoutWatch),
        not(invariant),
        delivered == List(("w", "x", false, 1)),
      })

  // Witness 11: Direct external DWN while a prior Terminated is already in
  // terminatedQueued is ignored in Ok mode (#1916).
  run externalDwnIgnoredWhileTerminatedQueuedTest =
    init
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(injectExternalDWN("w", "x"))
      .then(deliverDWN("w"))
      .expect(and {
        invariant,
        not(spuriousTerminatedQueued),
        normal.get("w") == 1,
        terminatedQueued.contains(("w", "x", 1)),
      })
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        not(spuriousTerminatedQueued),
        normal.get("w") == 0,
        delivered == List(("w", "x", false, 1)),
        deadLetters == List(),
      })

  // 18. DeliverDwnWhenNotWatching while a prior Terminated is already in
  //     terminatedQueued (#1916).
  run deliverExternalDwnWhileTerminatedQueuedTest =
    init
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(injectExternalDWN("w", "x"))
      .then(deliverDwnWhenNotWatchingFault("w"))
      .expect(and {
        not(noTerminatedWithoutWatch),
        not(invariant),
        spuriousTerminatedQueued,
        normal.get("w") == 2,
      })

  // 19. DropTerminatedOnDeliverDwn (#1922, EARS-DW-017, DeathWatchSpec.scala:134-142):
  //     deliverDWN drops the Terminated instead of enqueueing it to normal["w"],
  //     leaving owedTerminated("w", "c") with neither watching nor terminatedQueued.
  run dropTerminatedOnDeliverDwnTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(deliverDwnDropTerminatedFault("w"))
      .expect(and {
        not(stoppedWatcherReceivesTerminated),
        not(invariant),
        not(childHeld),
        normal.get("w") == 0,
        delivered == List(),
      })

  // Witness 12: Watch -> Unwatch -> Watch queued before delivery preserves
  // distinctness and FIFO order, leaving "w" registered in watchedBy("c").
  run watchUnwatchWatchBeforeDeliveryWitnessTest =
    init
      .then(watch("w", "c"))
      .then(unwatch("w", "c", 1))
      .then(watch("w", "c"))
      .expect(invariant and watchSys.size() == 3)
      .then(deliverWatch("c"))
      .then(deliverUnwatch("c"))
      .then(deliverWatch("c"))
      .expect(invariant and watchedBy.contains(("c", "w")))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        delivered == List(("w", "c", true, 1)),
        deadLetters == List(),
      })

  // Witness 13: Normal mailbox delivers queued Terminated messages in FIFO order.
  run normalMailboxFifoWitnessTest =
    init
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        delivered == List(("w", "x", true, 1), ("w", "c", true, 1)),
      })

  // 20. DropTerminatedOnInFlightWatch (#1922, EARS-DW-017):
  //     "c" finishes stopping before deliverWatch("c") runs; routeClosed("c")
  //     answers the in-flight Watch with DWN, and dropping Terminated there
  //     still violates stoppedWatcherReceivesTerminated.
  run dropTerminatedOnInFlightWatchTest =
    init
      .then(watch("w", "c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(routeClosed("c"))
      .then(deliverDwnDropTerminatedFault("w"))
      .expect(and {
        not(stoppedWatcherReceivesTerminated),
        not(invariant),
        not(childHeld),
        normal.get("w") == 0,
        delivered == List(),
      })

  // Witness 14 / 21: Stopping watcher registered in watchedBy("c") must still
  // receive a finishStop DWN; omitting it fails allWatchersNotifiedOnStop.
  run stoppingWatcherNotifiedOnStopWitnessTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("w"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .expect(and {
        invariant,
        allWatchersNotifiedOnStop,
        sentFinishDwn.contains(("w", "c")),
      })

  run stoppingWatcherDroppedOnStopTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("w"))
      .then(beginStop("c"))
      .then(finishStopDropExternalWatchersFault("c"))
      .expect(and {
        not(allWatchersNotifiedOnStop),
        not(invariant),
        not(sentFinishDwn.contains(("w", "c"))),
      })

  // 22. OmitNormalMsgOnDeliverDwn (#1922, EARS-DW-017):
  //     deliverDWN marks terminatedQueued without inserting the
  //     actual Terminated entry into normalMsgs; stoppedWatcherReceivesTerminated fails.
  run omitNormalMsgOnDeliverDwnTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(deliverDwnOmitNormalMsgFault("w"))
      .expect(and {
        not(stoppedWatcherReceivesTerminated),
        not(invariant),
        terminatedQueued.contains(("w", "c", 1)),
        normalMsgs == Set(),
      })

  // Witness 15: A cancelled older-generation Terminated at the head of normalMsgs
  // is dropped without consuming a recreated child's valid Terminated or owedTerminated,
  // and a subsequent separate watch cycle still delivers legitimately.
  run cancelledHeadPreservesNewerObligationWitnessTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(deliverDWN("w"))
      .then(unwatch("w", "c", 1))
      .then(recreateChild)
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        delivered == List(),
        owedTerminated.contains(("w", "c", 2)),
        terminatedQueued.contains(("w", "c", 2)),
      })
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        delivered == List(("w", "c", true, 2)),
        not(owedTerminated.contains(("w", "c", 2))),
      })
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        delivered == List(("w", "c", true, 2), ("w", "x", true, 1), ("w", "x", true, 1)),
      })

  // 23. DoubleDeliverSameCycle (#1930): delivering twice within one watch cycle
  //     fails noTerminatedWithoutWatch and noDuplicateNotice even if terminatedQueued
  //     was erroneously kept intact.
  run doubleDeliverSameCycleTest =
    init
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(receiveTerminatedKeepQueuedFault("w"))
      .expect(invariant and delivered == List(("w", "x", false, 1)))
      .then(receiveTerminated("w"))
      .expect(and {
        not(noTerminatedWithoutWatch),
        not(noDuplicateNotice),
        not(invariant),
        unqueuedTerminatedDelivered,
      })

  // 24. DoubleDeliverAfterRewatch (#1930): re-watching after receiveTerminatedKeepQueuedFault
  //     must not refill the delivery permit for the already-delivered entry.
  run doubleDeliverAfterRewatchTest =
    init
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(receiveTerminatedKeepQueuedFault("w"))
      .expect(invariant and delivered == List(("w", "x", false, 1)))
      .then(watch("w", "x"))
      .then(receiveTerminated("w"))
      .expect(and {
        not(noTerminatedWithoutWatch),
        not(noDuplicateNotice),
        not(invariant),
        unqueuedTerminatedDelivered,
      })

  // Witness 16: Overlapping same-UID DWNs without unwatch keep the head
  // delivery permit so Terminated(x) -> Terminated(c) -> Terminated(x) delivers
  // x then c (dropping the duplicate tail x), matching Pekko/Rust.
  run duplicateUidKeepsHeadPermissionWitnessTest =
    init
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(deliverDWN("w"))
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .then(receiveTerminated("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        delivered == List(("w", "x", true, 1), ("w", "c", true, 1)),
        normalMsgs == Set(),
        terminatedQueued == Set(),
      })

  // Witness 17: Re-watching "x" while its prior Terminated is still queued does
  // not lose the second watch cycle's permit when the prior Terminated is received.
  run rewatchBeforeReceiveTerminatedWitnessTest =
    init
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(watch("w", "x"))
      .then(receiveTerminated("w"))
      .expect(invariant and delivered == List(("w", "x", false, 1)) and watching.contains(("w", "x")))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        delivered == List(("w", "x", false, 1), ("w", "x", false, 1)),
        normalMsgs == Set(),
        terminatedQueued == Set(),
      })

  // 25. DropWatchAnswerAfterStop (#1922, EARS-DW-017): when "c" stops while
  //     Watch(c, w) is still in watchSys, dropping Watch without sending DWN
  //     must directly violate stoppedWatcherReceivesTerminated.
  run dropWatchAnswerAfterStopTest =
    init
      .then(watch("w", "c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(routeClosedNoAnswerFault("c"))
      .expect(and {
        not(stoppedWatcherReceivesTerminated),
        not(closedWatchAnswered),
        not(invariant),
      })

  // Witness 18: After unwatch("w", "x", 1) cancels a queued Terminated(x), queuing
  // Terminated(c) and then re-watching the same "x" (same UID) restores key
  // ("w", "x", 1) in terminatedQueued so Pekko/Rust deliver the head x before c
  // (x -> c) and drop the tail x (DeathWatch.scala:76, 82-94, 118-120).
  run rewatchAfterUnwatchOrderWitnessTest =
    init
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(unwatch("w", "x", 1))
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(deliverDWN("w"))
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .then(receiveTerminated("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        delivered == List(("w", "x", true, 1), ("w", "c", true, 1)),
        normalMsgs == Set(),
        terminatedQueued == Set(),
        termDeliveryBudget == Set(),
      })

  // 26. OmitDeliverOnReceiveTerminated (#1922, EARS-DW-017): consuming a queued
  //     Terminated from normalMsgs/terminatedQueued without recording delivery in
  //     delivered leaves owedTerminated unresolved and fails stoppedWatcherReceivesTerminated.
  run omitDeliverOnReceiveTerminatedTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(deliverDWN("w"))
      .then(receiveTerminatedOmitDeliverFault("w"))
      .expect(and {
        not(stoppedWatcherReceivesTerminated),
        not(invariant),
        delivered == List(),
        owedTerminated.contains(("w", "c", 1)),
        normalMsgs == Set(),
        terminatedQueued == Set(),
      })

  // 27. DoubleDeliverAfterUnwatchRewatchDwn (#2127): after receiveTerminatedKeepQueuedFault
  //     delivers Terminated(x), unwatch -> watch -> routeClosed -> deliverDWN grants
  //     a fresh same-UID budget, yet re-delivering the already-delivered FIFO head
  //     seq still violates noDuplicateNotice and noTerminatedWithoutWatch.
  run doubleDeliverAfterUnwatchRewatchDwnTest =
    init
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(receiveTerminatedKeepQueuedFault("w"))
      .expect(invariant and delivered == List(("w", "x", false, 1)))
      .then(unwatch("w", "x", 1))
      .then(watch("w", "x"))
      .then(routeClosed("x"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        not(noTerminatedWithoutWatch),
        not(noDuplicateNotice),
        not(invariant),
        unqueuedTerminatedDelivered,
      })

  // 28. ExternalWatcherDwnBeforeParent (#2127, EARS-DW-007): when parent "p" is
  //     not watching child "c" and external watcher "w" is, sending "w"'s DWN
  //     with an earlier seq than "p"'s DWN violates parentBeforeWatchers without
  //     duplicating "p"'s DWN.
  run externalWatcherDwnBeforeParentTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStopWatchersBeforeParentFault("c"))
      .expect(and {
        not(parentBeforeWatchers),
        not(invariant),
        noDuplicateNotice,
        watcherDwnBeforeParent,
      })

  // 29. ClosedWatchWrongDwn (#2127): closed-mailbox Watch answered with a
  //     mismatched UID DWN fails closedWatchAnswered via isMissingClosedWatchDwn.
  run closedWatchWrongDwnTest =
    init
      .then(watch("w", "x"))
      .then(routeClosedWrongDwnFault("x"))
      .expect(and {
        not(closedWatchAnswered),
        not(invariant),
        badClosedWatch,
      })

  // DeathWatchSpec.scala:194-213.
  run restartSilentUntilRetryLimitTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(failChild)
      .expect(invariant and childRestarts == 1 and phase.get("c") == PhaseOpen and dwnSys == Set())
      .then(failChild)
      .expect(invariant and childRestarts == 2 and phase.get("c") == PhaseOpen and dwnSys == Set())
      .then(failChild)
      .expect(invariant and phase.get("c") == PhaseStopping and dwnSys == Set())
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        phase.get("c") == PhaseClosed,
        dwnSys == Set(),
        normalMsgs == Set(),
        delivered == List(("w", "c", true, 1)),
      })

  run restartChildNotifiesTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(restartChildNotifiesFault)
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        not(noticeOnlyAfterStop),
        not(invariant),
        phase.get("c") == PhaseOpen,
        delivered == List(("w", "c", false, 1)),
      })

  // SupervisorHierarchySpec.scala:792-815 (GAP-SUP-008):
  // Supervisor "p" watches its own child "c". Allowed restarts keep "c" alive
  // without sending DWN or Terminated; exceeding MaxChildRestarts stops "c",
  // releases child tracking on the internal parent DWN (not(childHeld) and
  // parentDwnHandled), and delivers Terminated("c") to "p" once.
  run supervisorRestartSilentUntilRetryLimitTest =
    init
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(failChild)
      .expect(and {
        invariant,
        childRestarts == 1,
        phase.get("c") == PhaseOpen,
        childHeld,
        watching.contains(("p", "c")),
        dwnSys == Set(),
        normalMsgs == Set(),
        delivered == List(),
      })
      .then(failChild)
      .expect(and {
        invariant,
        childRestarts == 2,
        phase.get("c") == PhaseOpen,
        childHeld,
        watching.contains(("p", "c")),
        dwnSys == Set(),
        normalMsgs == Set(),
        delivered == List(),
      })
      .then(failChild)
      .expect(and {
        invariant,
        childRestarts == 2,
        phase.get("c") == PhaseStopping,
        childHeld,
        dwnSys == Set(),
      })
      .then(finishStop("c"))
      .expect(and {
        invariant,
        phase.get("c") == PhaseClosed,
        childHeld,
        dwnSys.map(m => (m._1, m._2, m._3, m._4)) == Set(("p", "c", true, 1)),
        owedTerminated.contains(("p", "c", 1)),
      })
      .then(deliverDWN("p"))
      .expect(and {
        invariant,
        not(childHeld),
        parentDwnHandled,
        not(watching.contains(("p", "c"))),
        terminatedQueued.contains(("p", "c", 1)),
        normal.get("p") == 1,
        delivered == List(),
      })
      .then(receiveTerminated("p"))
      .expect(and {
        invariant,
        phase.get("c") == PhaseClosed,
        not(childHeld),
        parentDwnHandled,
        dwnSys == Set(),
        normalMsgs == Set(),
        terminatedQueued == Set(),
        normal.get("p") == 0,
        delivered == List(("p", "c", true, 1)),
        deadLetters == List(),
      })

  // Negative control for SupervisorHierarchySpec.scala:792-815 (GAP-SUP-008):
  // After "c" exceeds MaxChildRestarts and stops, "p" handles the internal
  // parent DWN (releasing "c": not(childHeld) and parentDwnHandled) but drops
  // the watching supervisor's Terminated, failing stoppedWatcherReceivesTerminated.
  run supervisorRestartLimitDropTerminatedTest =
    init
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(failChild)
      .then(failChild)
      .then(failChild)
      .then(finishStop("c"))
      .then(deliverDwnDropTerminatedFault("p"))
      .expect(and {
        not(stoppedWatcherReceivesTerminated),
        not(invariant),
        phase.get("c") == PhaseClosed,
        childRestarts == 2,
        not(childHeld),
        parentDwnHandled,
        normal.get("p") == 0,
        delivered == List(),
      })

  // NKOTBWatcher watches and receives Terminated for each new ActorRef
  // under the same child name (DeathWatchSpec.scala:46-59, 247-254).
  run recreatedChildTerminatesTest =
    init
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(receiveTerminated("p"))
      .expect(invariant and delivered == List(("p", "c", true, 1)))
      .then(recreateChild)
      .then(watch("p", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(receiveTerminated("p"))
      .expect(and {
        invariant,
        not(childHeld),
        normalMsgs == Set(),
        delivered == List(("p", "c", true, 1), ("p", "c", true, 2)),
      })

  action queueTwoChildIncarnations =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(deliverDWN("w"))
      .then(recreateChild)
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(deliverDWN("w"))

  run queuedChildIncarnationsBothDeliverTest =
    queueTwoChildIncarnations
      .expect(invariant and terminatedQueued == Set(("w", "c", 1), ("w", "c", 2)) and normal.get("w") == 2)
      .then(receiveTerminated("w"))
      .expect(invariant and terminatedQueued == Set(("w", "c", 2)) and delivered == List(("w", "c", true, 1)))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        terminatedQueued == Set(),
        normalMsgs == Set(),
        delivered == List(("w", "c", true, 1), ("w", "c", true, 2)),
      })

  run queuedChildIncarnationsUnwatchOldTest =
    queueTwoChildIncarnations
      .then(unwatch("w", "c", 1))
      .expect(invariant and terminatedQueued == Set(("w", "c", 2)) and normal.get("w") == 2)
      .then(receiveTerminated("w"))
      .then(receiveTerminated("w"))
      .expect(invariant and normalMsgs == Set() and delivered == List(("w", "c", true, 2)))

  run receiveTerminatedByNameTest =
    queueTwoChildIncarnations
      .then(receiveTerminatedByNameFault("w"))
      .expect(not(stoppedWatcherReceivesTerminated) and not(invariant))
      .then(receiveTerminated("w"))
      .expect(and {
        not(stoppedWatcherReceivesTerminated),
        not(invariant),
        normalMsgs == Set(),
        delivered == List(("w", "c", true, 1)),
      })

  // --- #2410: a watch asked for from outside the run of the watcher ---

  // The Watch waits behind the Terminate of "c", so only the dead letters
  // answer it, and they cannot tell that "c" existed.
  run askedWatchBehindStopTest =
    init
      .then(askStop("c"))
      .then(askWatch("w", "c"))
      .expect(invariant and watching == Set())
      .then(deliverAsked("w"))
      .expect(invariant and watching == Set(("w", "c")) and watchedBy == Set())
      .then(deliverStop("c"))
      .then(finishStop("c"))
      .expect(invariant and dwnSys.map(m => m._1) == Set("p"))
      .then(routeClosed("c"))
      .then(deliverDWN("p"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        delivered == List(("w", "c", true, 1)),
        deliveredConfirmed == List(false),
        deadLetters == List(),
      })

  run closedWatchConfirmsExistenceTest =
    init
      .then(askStop("c"))
      .then(askWatch("w", "c"))
      .then(deliverAsked("w"))
      .then(deliverStop("c"))
      .then(finishStop("c"))
      .then(routeClosedConfirmsFault("c"))
      .expect(not(closedWatchAnswered) and not(invariant))

  // The two requests keep their order on the way to "c".
  run askedWatchBehindUnwatchTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(askUnwatch("w", "c"))
      .then(askWatch("w", "c"))
      .then(deliverAsked("w"))
      .expect(invariant and watching == Set())
      .then(deliverAsked("w"))
      .then(deliverUnwatch("c"))
      .then(deliverWatch("c"))
      .expect(invariant and watchedBy == Set(("c", "w")))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(and {
        invariant,
        delivered == List(("w", "c", true, 1)),
        deliveredConfirmed == List(true),
      })

  // Watching "c" twice, or unwatching what is not watched, sends nothing to "c".
  // An unwatch also cancels the Terminated that waits in the mailbox.
  run askedAgainTest =
    init
      .then(askWatch("w", "c"))
      .then(askWatch("w", "c"))
      .then(deliverAsked("w"))
      .then(deliverAsked("w"))
      .expect(invariant and watchSys == Set(mkWatch("c", "w", 2)))
      .then(deliverWatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(deliverDWN("w"))
      .expect(invariant and terminatedQueued == Set(("w", "c", 1)))
      .then(askUnwatch("w", "c"))
      .then(deliverAsked("w"))
      .then(receiveTerminated("w"))
      .expect(invariant and watchSys == Set() and delivered == List())

  // The dead letters answer a closed watcher, whose own mailbox is closed.
  run askedOfClosedWatcherTest =
    init
      .then(askWatch("x", "w"))
      .then(routeClosed("x"))
      .expect(invariant and watching == Set() and dwnSys == Set(mkDwn("x", "w", false, 1, 1)))
      .then(routeClosed("x"))
      .then(askUnwatch("x", "w"))
      .then(routeClosed("x"))
      .then(askWatch("x", "d"))
      .then(routeClosed("x"))
      .expect(and {
        invariant,
        watchSys == Set(),
        dwnSys == Set(),
        deadLetters == List(EvSuppressedDwn),
      })

  // "p" watches "w" while it waits for "c", and takes it back when it ends.
  run askedWatchWhileStoppingTest =
    init
      .then(askWatch("p", "w"))
      .then(beginStop("p"))
      .then(deliverAsked("p"))
      .then(deliverWatch("w"))
      .expect(invariant and watching == Set(("p", "w")) and watchedBy == Set(("w", "p")))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .then(deliverDWN("p"))
      .then(finishStop("p"))
      .expect(invariant and watching == Set() and watchSys.map(m => (m._1, m._2, m._3)) == Set(("w", KindUnwatch, "p")))
      .then(deliverUnwatch("w"))
      .expect(invariant and watchedBy == Set())

  run finishStopKeepsAskedWatchTest =
    init
      .then(beginStop("c"))
      .then(askWatch("c", "w"))
      .then(deliverAsked("c"))
      .then(finishStopKeepAskedWatchFault("c"))
      .expect(not(stoppingWatcherUnwatches) and not(invariant))

  // The Unwatch that still waits in the mailbox of "c" removes the new entry,
  // and "w" never hears that "c" ended.
  run watchWrittenAheadOfUnwatchTest =
    init
      .then(watch("w", "c"))
      .then(deliverWatch("c"))
      .then(unwatch("w", "c", 1))
      .then(askWatchWritesTablesFault("w", "c"))
      .then(deliverUnwatch("c"))
      .then(beginStop("c"))
      .then(finishStop("c"))
      .expect(not(stoppedWatcherReceivesTerminated) and not(invariant))

  run queuedRequestsKeepTheInvariantTest =
    init.then(20.reps(_ => stepWithRequests.expect(invariant)))

  run watchDeadLettersSilentTest =
    init
      .then(watch("w", "d"))
      .then(routeClosed("d"))
      .expect(invariant and dwnSys == Set() and delivered == List() and deadLetters == List())

  run deadLettersWatchAnswerTest =
    init
      .then(watch("w", "d"))
      .then(routeDeadLettersWatchAnswerFault)
      .expect(not(closedWatchAnswered) and not(invariant))
      .then(deliverDWN("w"))
      .then(receiveTerminated("w"))
      .expect(not(invariant) and delivered == List(("w", "d", false, 1)))
}

// The traces that outside_watch_mbt_test.rs replays on the executor (#2410).
// Pekko runs a mailbox to its end on one thread (Mailbox.scala:262-272), so here
// one actor is in its run at a time, and the outside asks between the runs. A
// message to a closed mailbox is answered by its sender (Mailboxes.scala:54-66),
// so it is answered before anything else. Left out are the restart of "p" and a new
// "c", which the runs of the module above cover.
module death_watch_outside_replay {
  import death_watch_model as m

  // The actor whose mailbox ran last, or "" when the outside acted after it.
  var turn: str

  def hasSystemMail(a: str): bool = or {
    m::watchSys.exists(x => x._1 == a),
    m::dwnSys.exists(x => x._1 == a),
  }

  // "p" ends in the turn in which it hears of the end of its last child
  // (FaultHandling.scala:327-351).
  def canFinish(a: str): bool = and {
    m::phase.get(a) == m::PhaseStopping,
    a != "p" or not(m::childHeld),
  }

  // A stopping actor leaves its normal messages (FaultHandling.scala:203).
  def hasWork(a: str): bool = or {
    canFinish(a),
    hasSystemMail(a),
    m::phase.get(a) == m::PhaseOpen and m::normal.get(a) > 0,
  }

  val closedWithMail: Set[str] =
    m::Actors.filter(a => m::phase.get(a) == m::PhaseClosed and hasSystemMail(a))

  val turnGoesOn: bool = turn != "" and m::phase.get(turn) != m::PhaseClosed and hasWork(turn)

  // Every run is at its end, and the outside or the next run may come.
  val settled: bool = closedWithMail == Set() and not(turnGoesOn)

  def nextIs(a: str, kinds: Set[int]): bool = m::watchSys.exists(x => and {
    x._1 == a,
    kinds.contains(x._2),
    m::isEarliestSys(m::watchSys, m::dwnSys, a, x._4),
  })

  action init: bool = all {
    m::init,
    turn' = "",
  }

  action answerClosed: bool = all {
    closedWithMail != Set(),
    nondet a = oneOf(closedWithMail)
    m::routeClosed(a),
    turn' = turn,
  }

  action handleNext(a: str): bool =
    if (canFinish(a)) m::finishStop(a)
    else if (nextIs(a, Set(m::KindWatch, m::KindUnwatch))) m::deliverWatchRequest(a, Set(m::KindWatch, m::KindUnwatch))
    else if (nextIs(a, Set(m::KindAskedWatch, m::KindAskedUnwatch))) m::deliverAsked(a)
    else if (nextIs(a, Set(m::KindTerminate))) m::deliverStop(a)
    else if (hasSystemMail(a)) m::deliverDWN(a)
    else m::receiveTerminated(a)

  action continueRun: bool = all {
    closedWithMail == Set(),
    turnGoesOn,
    handleNext(turn),
    turn' = turn,
  }

  action startRun: bool = all {
    settled,
    nondet a = oneOf(m::LiveInitCells)
    all {
      m::phase.get(a) != m::PhaseClosed,
      hasWork(a),
      handleNext(a),
      turn' = a,
    }
  }

  action askWatch: bool = all {
    settled,
    nondet s = oneOf(m::LiveInitCells)
    nondet t = oneOf(m::Actors)
    m::askWatch(s, t),
    turn' = "",
  }

  action askUnwatch: bool = all {
    settled,
    nondet s = oneOf(m::LiveInitCells)
    nondet t = oneOf(m::Actors)
    m::askUnwatch(s, t),
    turn' = "",
  }

  // Late, and only while three actors are open: a walk of the simulator then has
  // watches to end, and goes on after them.
  action askStop: bool = all {
    settled,
    m::nextSeq >= 8,
    m::LiveInitCells.filter(a => m::phase.get(a) == m::PhaseOpen).size() >= 3,
    nondet t = oneOf(m::LiveInitCells)
    m::askStop(t),
    turn' = "",
  }

  action watchInside: bool = all {
    settled,
    nondet s = oneOf(m::LiveInitCells)
    nondet t = oneOf(m::Actors)
    m::watch(s, t),
    turn' = "",
  }

  action unwatchInside: bool = all {
    settled,
    nondet s = oneOf(m::LiveInitCells)
    nondet t = oneOf(m::Actors)
    m::unwatch(s, t, 1),
    turn' = "",
  }

  // The simulator picks each entry as often as the others, so startRun stands
  // here three times to come about as often as a request.
  action step: bool = any {
    answerClosed,
    continueRun,
    startRun,
    startRun,
    startRun,
    askWatch,
    askUnwatch,
    askStop,
    watchInside,
    unwatchInside,
  }
}

// Which entry of the watch tables a reference to a remote actor finds, and whom a
// stopping actor tells first. remote_watch_mbt_test.rs replays these traces on the
// executor (#2503). The modules above know an actor by its name, so neither shows there.
//
// The local actor "w" watches remote actors, and remote and local actors watch the local
// actor "t". Whatever names a remote actor comes from a message, so each step decodes a
// reference of its own, with an endpoint of its own.
//
// | Action                    | Pekko v2.0.0 source                                         |
// |---------------------------|-------------------------------------------------------------|
// | entryOf                   | ActorRef.scala:181-184 (equals: path and uid),              |
// |                           | dungeon/DeathWatch.scala:30-31 (both tables hold ActorRefs) |
// | watch, unwatch            | dungeon/DeathWatch.scala:36-50, 68-80                       |
// | remoteEnds                | dungeon/DeathWatch.scala:100-116 (watchedActorTerminated)   |
// | addWatcher, removeWatcher | dungeon/DeathWatch.scala:183-216 (addWatcher, remWatcher)   |
// | stop                      | dungeon/DeathWatch.scala:134-164 (tellWatchersWeDied)       |
//
// Each step runs until every mailbox is empty. Left out are the parent, which hears of the
// end by itself, the order inside one group, which is that of a Set in Pekko, and a watch
// of an actor that has stopped. The modules above have the first and the last.
module death_watch_remote_replay {
  // The path and the uid of an actor.
  type Id = (str, int)
  type Ref = { id: Id, isLocal: bool, endpoint: int }
  // Watchers that were told one after the other and are all local or all remote.
  type Group = { isLocal: bool, ids: Set[Id] }

  // Two of them have one path and differ in the uid.
  pure val RemoteIds: Set[Id] = Set(("worker", 1), ("worker", 2), ("other", 1))
  // A reference to a local actor always has the endpoint of that actor.
  pure val LocalRefs: Set[Ref] = Set(
    { id: ("one", 1), isLocal: true, endpoint: 1 },
    { id: ("two", 2), isLocal: true, endpoint: 2 }
  )

  var watching: Set[Ref]
  var watchedBy: Set[Ref]
  // The endpoint of the reference that is decoded next.
  var nextEndpoint: int
  var stopped: bool
  // The actors whose Terminated "w" received.
  var delivered: List[Id]
  // The watchers of "t" in the order in which they were told of its end.
  var told: List[Group]
  // Whom "w" and the watchers of "t" asked for, whatever the tables hold.
  var wanted: Set[Id]
  var subscribed: Set[Id]

  // What two references have in common when they find the same entry.
  pure def entryOf(ref: Ref): (Id, int) =
    if (ref.isLocal) (ref.id, ref.endpoint) else (ref.id, 0)

  pure def holds(table: Set[Ref], ref: Ref): bool = table.exists(x => entryOf(x) == entryOf(ref))

  pure def including(table: Set[Ref], ref: Ref): Set[Ref] =
    if (holds(table, ref)) table else table.union(Set(ref))

  pure def without(table: Set[Ref], ref: Ref): Set[Ref] = table.filter(x => entryOf(x) != entryOf(ref))

  // The passes of tellWatchersWeDied over the watchers, each with its value of ifLocal.
  pure val Passes: List[bool] = [false, true]

  pure def groupsOf(watchers: Set[Ref]): List[Group] =
    Passes
      .foldl([], (groups, ifLocal) =>
        groups.append({ isLocal: ifLocal, ids: watchers.filter(x => x.isLocal == ifLocal).map(x => x.id) }))
      .select(group => group.ids != Set())

  def decoded(id: Id): Ref = { id: id, isLocal: false, endpoint: nextEndpoint }

  action init: bool = all {
    watching' = Set(),
    watchedBy' = Set(),
    nextEndpoint' = 3,
    stopped' = false,
    delivered' = [],
    told' = [],
    wanted' = Set(),
    subscribed' = Set(),
  }

  action keepWatcher: bool = all {
    watching' = watching,
    delivered' = delivered,
    wanted' = wanted,
  }

  action keepWatchee: bool = all {
    watchedBy' = watchedBy,
    stopped' = stopped,
    told' = told,
    subscribed' = subscribed,
  }

  action watch: bool = {
    nondet id = oneOf(RemoteIds)
    all {
      watching' = including(watching, decoded(id)),
      wanted' = wanted.union(Set(id)),
      delivered' = delivered,
      nextEndpoint' = nextEndpoint + 1,
      keepWatchee,
    }
  }

  action unwatch: bool = {
    nondet id = oneOf(RemoteIds)
    all {
      watching' = without(watching, decoded(id)),
      wanted' = wanted.exclude(Set(id)),
      delivered' = delivered,
      nextEndpoint' = nextEndpoint + 1,
      keepWatchee,
    }
  }

  // A DeathWatchNotification comes in for "w". One that finds no watch gives no Terminated.
  action remoteEnds: bool = {
    nondet id = oneOf(RemoteIds)
    all {
      watching' = without(watching, decoded(id)),
      wanted' = wanted.exclude(Set(id)),
      delivered' = if (holds(watching, decoded(id))) delivered.append(id) else delivered,
      nextEndpoint' = nextEndpoint + 1,
      keepWatchee,
    }
  }

  action addWatcher: bool = {
    nondet watcher = oneOf(LocalRefs.union(RemoteIds.map(id => decoded(id))))
    all {
      not(stopped),
      watchedBy' = including(watchedBy, watcher),
      subscribed' = subscribed.union(Set(watcher.id)),
      nextEndpoint' = nextEndpoint + 1,
      stopped' = stopped,
      told' = told,
      keepWatcher,
    }
  }

  action removeWatcher: bool = {
    nondet watcher = oneOf(LocalRefs.union(RemoteIds.map(id => decoded(id))))
    all {
      not(stopped),
      watchedBy' = without(watchedBy, watcher),
      subscribed' = subscribed.exclude(Set(watcher.id)),
      nextEndpoint' = nextEndpoint + 1,
      stopped' = stopped,
      told' = told,
      keepWatcher,
    }
  }

  // Only while a remote and a local actor watch "t": the order shows with both.
  action stop: bool = all {
    not(stopped),
    watchedBy.exists(x => x.isLocal),
    watchedBy.exists(x => not(x.isLocal)),
    stopped' = true,
    told' = groupsOf(watchedBy),
    watchedBy' = Set(),
    subscribed' = subscribed,
    nextEndpoint' = nextEndpoint,
    keepWatcher,
  }

  action step: bool = any {
    watch,
    unwatch,
    remoteEnds,
    addWatcher,
    removeWatcher,
    stop,
  }

  // One entry for each actor that was asked for, and none for another.
  pure def isTableOf(table: Set[Ref], ids: Set[Id]): bool = and {
    table.map(x => x.id) == ids,
    table.size() == ids.size(),
  }

  // `quint run` checks this in every state of the replay.
  invariant contractKept = and {
    isTableOf(watching, wanted),
    not(stopped) implies isTableOf(watchedBy, subscribed),
    // Each watcher is told, and no remote one after a local one.
    stopped implies and {
      told.foldl(Set(), (ids, group) => ids.union(group.ids)) == subscribed,
      told.indices().forall(i => i > 0 implies told[i].isLocal),
    },
  }
}
