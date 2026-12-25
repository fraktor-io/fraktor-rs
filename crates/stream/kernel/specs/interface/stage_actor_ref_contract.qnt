// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of GraphStageLogic.getStageActor / StageActor
// (single FunctionRef per stage, become, watch / unwatch, Terminated filtering, PoisonPill / Kill,
// lazy MPSC dispatch with IDLE / SCHEDULED / STOPPED election, stop on stage completion)
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:205-320 (StageActor)
//   - stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:336-500 (LazyDispatch)
//   - stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1545-1625,1650-1660
//   - stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/StageActorRefSpec.scala:45-371
//
// Rust-specific abnormal transitions (owner approval 2026-12-10):
//   (1) in-flight / deferred: a message polled by the drain (`current`) but not yet handled, and the
//       IDLE publish that must recheck the queue so no message is stranded.
//   (2) Drop of queued work: stage completion stops the dispatch and drops queued messages unhandled.
//   (3) Re-entry: getStageActor called inside the handler reuses the same ref (become), and a tell to
//       self from inside the handler is queued instead of running the handler recursively.
module stage_actor_ref {
  pure val MAX_TELLS = 4
  pure val MAX_QUEUE = 3

  pure val MSG_POISON = 0
  pure val MSG_ADD = 1
  pure val MSG_ADD_AND_TELL = 2
  pure val MSG_BECOME_ECHO = 3
  pure val MSG_CALL_GET_STAGE_ACTOR = 4
  pure val MSG_STOP_NOW = 5
  pure val MSG_SELF_TELL = 6
  pure val MSG_TARGET_TERMINATED = 7
  pure val MSG_KILL = 8
  pure val NO_MSG = -9

  pure val BEHAVIOR_SUM = 0
  pure val BEHAVIOR_ECHO = 1

  pure val IDLE = 0
  pure val SCHEDULED = 1
  pure val STOPPED = 2

  pure val WATCHER_NONE = 0
  pure val WATCHER_WATCHING = 1
  pure val WATCHER_UNWATCHED = 2
  pure val WATCHER_GOT_TERMINATED = 3

  pure val DONE_NONE = 0
  pure val DONE_STOP_NOW = 1
  pure val DONE_UPSTREAM = 2
  pure val DONE_POISON = 3

  type StageActorState = {
    refCreations: int,
    behavior: int,
    sum: int,
    sumAtBecome: int,
    queue: List[int],
    current: int,
    dispatch: int,
    maxDepth: int,
    replies: int,
    handled: int,
    handledAtStop: int,
    stageDone: bool,
    doneBy: int,
    tells: int,
    deadLetters: int,
    warnings: int,
    watcher: int,
    terminatedSent: int,
    targetWatched: bool,
    targetTerminatedDelivered: int,
  }

  var s: StageActorState

  // GraphStage.scala:1650-1660 afterPostStop → StageActor.stop; watchers receive Terminated
  pure def stopStage(st: StageActorState, by: int): StageActorState =
    val notified = if (st.watcher == WATCHER_WATCHING)
      { ...st, watcher: WATCHER_GOT_TERMINATED, terminatedSent: st.terminatedSent + 1 }
    else st
    { ...notified, stageDone: true, doneBy: by, dispatch: STOPPED, queue: List(), current: NO_MSG,
      handledAtStop: st.handled }

  // GraphStage.scala:283-296 internalReceive: Terminated passes only while watching, then unwatches
  pure def handle(st: StageActorState, m: int): StageActorState =
    val counted = { ...st, handled: st.handled + 1, maxDepth: if (st.maxDepth < 1) 1 else st.maxDepth }
    if (m == MSG_TARGET_TERMINATED)
      // unwatch first, then hand the Terminated to the current behavior (ECHO replies to it as well)
      if (counted.targetWatched)
        val unwatched = { ...counted, targetWatched: false,
                          targetTerminatedDelivered: counted.targetTerminatedDelivered + 1 }
        if (unwatched.behavior == BEHAVIOR_ECHO) { ...unwatched, replies: unwatched.replies + 1 } else unwatched
      else counted
    else if (counted.behavior == BEHAVIOR_ECHO) { ...counted, replies: counted.replies + 1 }
    else if (m == MSG_ADD) { ...counted, sum: counted.sum + 1 }
    else if (m == MSG_ADD_AND_TELL) { ...counted, sum: counted.sum + 1, replies: counted.replies + 1 }
    else if (m == MSG_BECOME_ECHO) { ...counted, behavior: BEHAVIOR_ECHO, sumAtBecome: counted.sum }
    // GraphStage.scala:1589-1602 — existing StageActor: become, same ref returned
    else if (m == MSG_CALL_GET_STAGE_ACTOR) { ...counted, replies: counted.replies + 1 }
    else if (m == MSG_STOP_NOW) stopStage(counted, DONE_STOP_NOW)
    // a tell to self from inside the handler goes through the queue
    else if (m == MSG_SELF_TELL) { ...counted, queue: counted.queue.append(MSG_ADD) }
    else counted

  pure val initial: StageActorState = {
    refCreations: 1, behavior: BEHAVIOR_SUM, sum: 0, sumAtBecome: 0, queue: List(), current: NO_MSG, dispatch: IDLE,
    maxDepth: 0, replies: 0, handled: 0, handledAtStop: 0, stageDone: false, doneBy: DONE_NONE, tells: 0,
    deadLetters: 0, warnings: 0, watcher: WATCHER_NONE, terminatedSent: 0, targetWatched: false,
    targetTerminatedDelivered: 0,
  }

  action init: bool = s' = initial

  // GraphStage.scala:396-404 LazyDispatch.apply — enqueue unless stopped, elect one drain IDLE → SCHEDULED
  pure def enqueue(st: StageActorState, m: int): StageActorState =
    if (st.stageDone or st.dispatch == STOPPED) { ...st, deadLetters: st.deadLetters + 1 }
    else { ...st, queue: st.queue.append(m), dispatch: SCHEDULED }

  action tell(m: int): bool = all {
    s.tells < MAX_TELLS,
    s.queue.length() < MAX_QUEUE,
    s' = if (m == MSG_POISON or m == MSG_KILL)
           if (s.stageDone) { ...s, deadLetters: s.deadLetters + 1, tells: s.tells + 1 }
           else { ...s, warnings: s.warnings + 1, tells: s.tells + 1 }
         else { ...enqueue(s, m), tells: s.tells + 1 },
  }

  // DeathWatch notification for the watched target arrives through the same queue
  action targetTerminates: bool = all {
    s.queue.length() < MAX_QUEUE,
    s.targetTerminatedDelivered == 0,
    s' = enqueue(s, MSG_TARGET_TERMINATED),
  }

  action stageWatchesTarget: bool = all {
    not(s.stageDone),
    not(s.targetWatched),
    s.targetTerminatedDelivered == 0,
    s' = { ...s, targetWatched: true },
  }

  action stageWatchesStoppedTarget: bool = all {
    not(s.stageDone),
    not(s.targetWatched) or s.queue.indices().exists(i => s.queue[i] == MSG_TARGET_TERMINATED)
      or s.current == MSG_TARGET_TERMINATED,
    s.targetTerminatedDelivered == 0,
    s.queue.length() < MAX_QUEUE,
    s' = enqueue({ ...s, targetWatched: true }, MSG_TARGET_TERMINATED),
  }

  // GraphStage.scala:425-470 drain — poll one message (in-flight)
  action drainPoll: bool = all {
    not(s.stageDone),
    s.dispatch == SCHEDULED,
    s.current == NO_MSG,
    s.queue.length() > 0,
    s' = { ...s, current: s.queue.head(), queue: s.queue.tail() },
  }

  action drainHandle: bool = all {
    not(s.stageDone),
    s.current != NO_MSG,
    val handled = handle({ ...s, current: NO_MSG }, s.current)
    // publishIdleOrSchedule rechecks the queue before going IDLE
    s' = if (handled.stageDone or handled.queue.length() > 0) handled else { ...handled, dispatch: IDLE },
  }

  // Source.maybe completes → stage completes → StageActor stops
  action upstreamCompletes: bool = all {
    not(s.stageDone),
    s' = stopStage(s, DONE_UPSTREAM),
  }

  // A watch registered after the stage stopped is answered with Terminated at once
  action externalWatch: bool = all {
    s.watcher == WATCHER_NONE,
    s' = if (s.stageDone) { ...s, watcher: WATCHER_GOT_TERMINATED, terminatedSent: s.terminatedSent + 1 }
         else { ...s, watcher: WATCHER_WATCHING },
  }

  action externalUnwatch: bool = all {
    s.watcher == WATCHER_WATCHING,
    s' = { ...s, watcher: WATCHER_UNWATCHED },
  }

  action idle: bool = s' = s

  action step: bool = any {
    { nondet m = Set(MSG_POISON, MSG_KILL, MSG_ADD, MSG_ADD_AND_TELL, MSG_BECOME_ECHO, MSG_CALL_GET_STAGE_ACTOR,
                     MSG_STOP_NOW, MSG_SELF_TELL).oneOf()
      tell(m) },
    targetTerminates,
    stageWatchesTarget,
    stageWatchesStoppedTarget,
    drainPoll,
    drainHandle,
    upstreamCompletes,
    externalWatch,
    externalUnwatch,
    idle,
  }

  // --- Invariants ---
  val singleStageActorRefPerStage = s.refCreations == 1
  val noHandlerRunsAfterStop = s.stageDone implies s.handled == s.handledAtStop
  val stopReleasesQueuedMessages = s.stageDone implies (s.dispatch == STOPPED and s.queue.length() == 0
                                                         and s.current == NO_MSG)
  val handlerNeverNested = s.maxDepth <= 1
  val becomeReplacesBehavior = s.behavior == BEHAVIOR_ECHO implies s.sum == s.sumAtBecome
  val idleOnlyWithEmptyQueue = s.dispatch == IDLE implies (s.queue.length() == 0 and s.current == NO_MSG)
  val terminatedOnlyAfterStopAndOnce =
    (s.watcher == WATCHER_GOT_TERMINATED implies s.stageDone) and s.terminatedSent <= 1
  val unwatchedWatcherNeverNotified = s.watcher == WATCHER_UNWATCHED implies s.terminatedSent == 0
  val targetTerminatedDeliveredAtMostOnce = s.targetTerminatedDelivered <= 1
  val poisonPillAndKillNeverStopStage = s.doneBy != DONE_POISON

  val invariant = and {
    singleStageActorRefPerStage,
    noHandlerRunsAfterStop,
    stopReleasesQueuedMessages,
    handlerNeverNested,
    becomeReplacesBehavior,
    idleOnlyWithEmptyQueue,
    terminatedOnlyAfterStopAndOnce,
    unwatchedWatcherNeverNotified,
    targetTerminatedDeliveredAtMostOnce,
    poisonPillAndKillNeverStopStage,
  }

  // --- Negative-control bug actions ---
  // (3) getStageActor inside the handler allocates a second FunctionRef
  action bugNewRefOnReentrantGetStageActor: bool = all {
    not(s.stageDone),
    s.current == MSG_CALL_GET_STAGE_ACTOR,
    s' = { ...handle({ ...s, current: NO_MSG }, s.current), refCreations: s.refCreations + 1 },
  }

  // (3) a tell to self runs the handler recursively
  action bugSynchronousSelfTell: bool = all {
    not(s.stageDone),
    s.current == MSG_SELF_TELL,
    s' = { ...s, current: NO_MSG, handled: s.handled + 2, sum: s.sum + 1, maxDepth: 2 },
  }

  // (2) a queued message is handled after the stage stopped
  action bugHandleQueuedAfterStop: bool = all {
    not(s.stageDone),
    s.queue.length() > 0,
    s' = { ...stopStage(s, DONE_UPSTREAM), handled: s.handled + 1 },
  }

  // (1) publish IDLE without rechecking: a message is stranded with no drain scheduled
  action bugIdleWithoutRecheck: bool = all {
    not(s.stageDone),
    s.queue.length() > 0,
    s' = { ...s, dispatch: IDLE },
  }

  action bugPoisonPillStopsStage: bool = all {
    not(s.stageDone),
    s' = stopStage(s, DONE_POISON),
  }

  action bugDeliverTargetTerminatedTwice: bool = all {
    s.targetTerminatedDelivered == 1,
    s' = { ...s, targetTerminatedDelivered: 2 },
  }

  action bugNotifyUnwatchedWatcher: bool = all {
    s.watcher == WATCHER_UNWATCHED,
    s' = { ...stopStage(s, DONE_UPSTREAM), terminatedSent: s.terminatedSent + 1 },
  }

  // the old behavior keeps handling messages after become
  action bugOldBehaviorAfterBecome: bool = all {
    not(s.stageDone),
    s.behavior == BEHAVIOR_ECHO,
    s.current == MSG_ADD,
    s' = { ...s, current: NO_MSG, handled: s.handled + 1, sum: s.sum + 1, maxDepth: 1 },
  }

  action mutantStep: bool = any { step, bugPoisonPillStopsStage }

  // --- Positive witness runs ---
  run receiveMessagesInOrderTest =
    init
      .then(tell(MSG_ADD)).then(tell(MSG_ADD)).then(tell(MSG_ADD))
      .then(drainPoll).then(drainHandle)
      .then(drainPoll).then(drainHandle)
      .then(drainPoll).then(drainHandle)
      .expect(and { invariant, s.sum == 3, s.dispatch == IDLE })
      .then(tell(MSG_STOP_NOW)).then(drainPoll).then(drainHandle)
      .expect(and { invariant, s.stageDone, s.doneBy == DONE_STOP_NOW, s.sum == 3 })

  run replyToSenderTest =
    init
      .then(tell(MSG_ADD_AND_TELL)).then(drainPoll).then(drainHandle)
      .then(tell(MSG_ADD_AND_TELL)).then(drainPoll).then(drainHandle)
      .expect(and { invariant, s.sum == 2, s.replies == 2 })

  run reentrantGetStageActorReusesRefTest =
    init
      .then(tell(MSG_CALL_GET_STAGE_ACTOR)).then(drainPoll).then(drainHandle)
      .then(tell(MSG_ADD_AND_TELL)).then(drainPoll).then(drainHandle)
      .expect(and { invariant, s.refCreations == 1, s.replies == 2, s.sum == 1 })

  run becomeSwitchesBehaviorTest =
    init
      .then(tell(MSG_ADD)).then(tell(MSG_BECOME_ECHO)).then(tell(MSG_ADD))
      .then(drainPoll).then(drainHandle)
      .then(drainPoll).then(drainHandle)
      .then(drainPoll).then(drainHandle)
      .expect(and { invariant, s.sum == 1, s.behavior == BEHAVIOR_ECHO, s.replies == 1 })

  run watchedStageSendsTerminatedOnStopTest =
    init
      .then(externalWatch)
      .then(tell(MSG_ADD_AND_TELL)).then(drainPoll).then(drainHandle)
      .then(upstreamCompletes)
      .expect(and { invariant, s.watcher == WATCHER_GOT_TERMINATED, s.terminatedSent == 1 })

  run watchAfterStopGetsTerminatedTest =
    init
      .then(upstreamCompletes)
      .then(externalWatch)
      .expect(and { invariant, s.watcher == WATCHER_GOT_TERMINATED, s.terminatedSent == 1 })

  run unwatchedStageSendsNoTerminatedTest =
    init
      .then(externalWatch)
      .then(externalUnwatch)
      .then(upstreamCompletes)
      .expect(and { invariant, s.watcher == WATCHER_UNWATCHED, s.terminatedSent == 0 })

  run poisonPillAndKillIgnoredWithWarningTest =
    init
      .then(tell(MSG_POISON))
      .then(tell(MSG_KILL))
      .then(tell(MSG_ADD)).then(drainPoll).then(drainHandle)
      .expect(and { invariant, s.warnings == 2, not(s.stageDone), s.sum == 1 })

  run stopDropsQueuedAndInFlightMessagesTest =
    init
      .then(tell(MSG_ADD)).then(tell(MSG_ADD)).then(tell(MSG_ADD))
      .then(drainPoll)
      .then(upstreamCompletes)
      .then(tell(MSG_ADD))
      .expect(and { invariant, s.stageDone, s.handled == 0, s.queue == [], s.deadLetters == 1 })

  run selfTellIsQueuedNotNestedTest =
    init
      .then(tell(MSG_SELF_TELL)).then(drainPoll).then(drainHandle)
      .expect(and { invariant, s.queue == [MSG_ADD], s.dispatch == SCHEDULED, s.sum == 0 })
      .then(drainPoll).then(drainHandle)
      .expect(and { invariant, s.sum == 1, s.dispatch == IDLE })

  run watchedTargetTerminatedDeliveredOnceTest =
    init
      .then(stageWatchesTarget)
      .then(targetTerminates)
      .then(drainPoll).then(drainHandle)
      .expect(and { invariant, s.targetTerminatedDelivered == 1, not(s.targetWatched) })

  run watchStoppedTargetDeliversTerminatedOnceTest =
    init
      .then(stageWatchesStoppedTarget)
      .then(stageWatchesStoppedTarget)
      .expect(s.queue == [MSG_TARGET_TERMINATED, MSG_TARGET_TERMINATED])
      .then(drainPoll).then(drainHandle)
      .then(drainPoll).then(drainHandle)
      .expect(and { invariant, s.targetTerminatedDelivered == 1, not(s.targetWatched), s.queue == [] })

  run watchedTargetTerminatedReachesCurrentBehaviorTest =
    init
      .then(stageWatchesTarget)
      .then(tell(MSG_BECOME_ECHO)).then(drainPoll).then(drainHandle)
      .then(targetTerminates)
      .then(drainPoll).then(drainHandle)
      .expect(and { invariant, s.targetTerminatedDelivered == 1, not(s.targetWatched), s.replies == 1 })

  run unwatchedTargetTerminatedIsDroppedTest =
    init
      .then(tell(MSG_BECOME_ECHO)).then(drainPoll).then(drainHandle)
      .then(targetTerminates)
      .then(drainPoll).then(drainHandle)
      .expect(and { invariant, s.targetTerminatedDelivered == 0, s.replies == 0 })

  // --- Negative-control runs ---
  run bugNewRefOnReentrantGetStageActorTest =
    init
      .then(tell(MSG_CALL_GET_STAGE_ACTOR)).then(drainPoll)
      .then(bugNewRefOnReentrantGetStageActor)
      .expect(not(singleStageActorRefPerStage) and not(invariant))

  run bugSynchronousSelfTellTest =
    init
      .then(tell(MSG_SELF_TELL)).then(drainPoll)
      .then(bugSynchronousSelfTell)
      .expect(not(handlerNeverNested) and not(invariant))

  run bugHandleQueuedAfterStopTest =
    init
      .then(tell(MSG_ADD))
      .then(bugHandleQueuedAfterStop)
      .expect(not(noHandlerRunsAfterStop) and not(invariant))

  run bugIdleWithoutRecheckTest =
    init
      .then(tell(MSG_ADD))
      .then(bugIdleWithoutRecheck)
      .expect(not(idleOnlyWithEmptyQueue) and not(invariant))

  run bugPoisonPillStopsStageTest =
    init
      .then(bugPoisonPillStopsStage)
      .expect(not(poisonPillAndKillNeverStopStage) and not(invariant))

  run bugDeliverTargetTerminatedTwiceTest =
    init
      .then(stageWatchesTarget)
      .then(targetTerminates)
      .then(drainPoll).then(drainHandle)
      .then(bugDeliverTargetTerminatedTwice)
      .expect(not(targetTerminatedDeliveredAtMostOnce) and not(invariant))

  run bugOldBehaviorAfterBecomeTest =
    init
      .then(tell(MSG_BECOME_ECHO)).then(drainPoll).then(drainHandle)
      .then(tell(MSG_ADD)).then(drainPoll)
      .then(bugOldBehaviorAfterBecome)
      .expect(not(becomeReplacesBehavior) and not(invariant))

  run bugNotifyUnwatchedWatcherTest =
    init
      .then(externalWatch)
      .then(externalUnwatch)
      .then(bugNotifyUnwatchedWatcher)
      .expect(not(unwatchedWatcherNeverNotified) and not(invariant))
}
