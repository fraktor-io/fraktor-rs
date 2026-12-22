// spec-kind: interface
// FSM transition listeners, nextStateData lifecycle, and Stash coupling.
//
// Pekko v2.0.0:
// - actor/src/main/scala/org/apache/pekko/actor/FSM.scala (lines 719-725, 834-914)
// - actor-tests/src/test/scala/org/apache/pekko/actor/FSMTransitionSpec.scala (lines 143-203)
// - actor-tests/src/test/java/org/apache/pekko/actor/AbstractFSMWithStashActorTest.java (lines 34-82)
//
// Extends the listener contract (#194) with (#1546):
// 1. `stateData` / `nextStateData` visibility during `onTransition` and
//    immediate clearing of `nextStateData` (`NoData`) once the transition
//    completes so `nextState` never retains stale references.
// 2. `stash()` in state 0 followed by `unstashAll()` + `goto(1)`, which
//    prepends stashed messages to the mailbox head so they are processed in
//    the new state (1) in FIFO order before any subsequent external message.
//    `SubscribeTransitionCallBack` and `UnsubscribeTransitionCallBack` are
//    ordinary messages to the FSM (FSM.scala:834-848), so they are external
//    messages too: `subscribe`, `unsubscribe`, `tick`, `stay` and `stashWork`
//    wait until the unstashed messages are delivered (`mailbox` is empty).
//    Only a stopped listener's notice is a system message (`processNotice`).
module fsm_transition {
  type NextData = NoData | SomeData({ value: int })
  type Action = Init | Subscribe | Unsubscribe | StopListener | ProcessNotice
    | Tick | GotoSameState | Stay | StashWork | UnstashAndGoto | DeliverUnstashed

  var state: int
  var stateData: int
  var nextStateData: NextData
  var transitionPrevData: int
  var transitionNextData: int
  var listeners: Set[int]
  var pending: Set[int]
  var gone: Set[int]
  var lastFrom: int
  var lastTo: int
  var liveNotified: Set[int]
  var sentToStopped: Set[int]
  var currentSent: Set[int]
  var tickLast: bool
  var stayLast: bool
  var stash: List[int]
  var mailbox: List[int]
  var deliveredWork: List[int]
  var deliveredInOldState: bool
  var lastAction: Action

  pure val allListeners = Set(1, 2)

  action init = all {
    state' = 0,
    stateData' = 0,
    nextStateData' = NoData,
    transitionPrevData' = 0,
    transitionNextData' = 0,
    listeners' = Set(),
    pending' = Set(),
    gone' = Set(),
    lastFrom' = 0,
    lastTo' = 0,
    liveNotified' = Set(),
    sentToStopped' = Set(),
    currentSent' = Set(),
    tickLast' = false,
    stayLast' = false,
    stash' = List(),
    mailbox' = List(),
    deliveredWork' = List(),
    deliveredInOldState' = false,
    lastAction' = Init,
  }

  action subscribe(l: int): bool = all {
    // An ordinary message: it comes after the unstashed messages.
    mailbox.length() == 0,
    listeners' = listeners.union(Set(l)),
    if (gone.contains(l)) all {
      // Already stopped and its notice processed: watching it again
      // enqueues a new notice at once, and the reply is dead-lettered.
      pending' = pending.union(Set(l)),
      currentSent' = currentSent,
    } else if (pending.contains(l)) all {
      // Stopped, notice not yet processed: the reply is dead-lettered.
      pending' = pending,
      currentSent' = currentSent,
    } else all {
      pending' = pending,
      currentSent' = currentSent.union(Set(l)),
    },
    state' = state,
    stateData' = stateData,
    nextStateData' = nextStateData,
    transitionPrevData' = transitionPrevData,
    transitionNextData' = transitionNextData,
    gone' = gone,
    lastFrom' = lastFrom,
    lastTo' = lastTo,
    liveNotified' = liveNotified,
    sentToStopped' = sentToStopped,
    tickLast' = false,
    stayLast' = false,
    stash' = stash,
    mailbox' = mailbox,
    deliveredWork' = deliveredWork,
    deliveredInOldState' = deliveredInOldState,
    lastAction' = Subscribe,
  }

  action unsubscribe(l: int): bool = all {
    // An ordinary message: it comes after the unstashed messages.
    mailbox.length() == 0,
    listeners' = listeners.exclude(Set(l)),
    state' = state,
    stateData' = stateData,
    nextStateData' = nextStateData,
    transitionPrevData' = transitionPrevData,
    transitionNextData' = transitionNextData,
    pending' = pending,
    gone' = gone,
    lastFrom' = lastFrom,
    lastTo' = lastTo,
    liveNotified' = liveNotified,
    sentToStopped' = sentToStopped,
    currentSent' = currentSent.exclude(Set(l)),
    tickLast' = false,
    stayLast' = false,
    stash' = stash,
    mailbox' = mailbox,
    deliveredWork' = deliveredWork,
    deliveredInOldState' = deliveredInOldState,
    lastAction' = Unsubscribe,
  }

  // A listener stops only while no unstashed message waits, and the machine
  // unstashes only while no stop notice waits (see `unstashAndGoto` and
  // `subscribe`): the replay delivers an unstashed message alone with
  // `run_one`, and processes a notice with `run_until_idle`, which would
  // deliver the unstashed messages too. Pekko handles the notice, a system
  // message, before them anyway; the model only leaves out the schedules
  // where both wait (#1546).
  action stopListener(l: int): bool = all {
    listeners.contains(l),
    mailbox.length() == 0,
    pending' = pending.union(Set(l)),
    state' = state,
    stateData' = stateData,
    nextStateData' = nextStateData,
    transitionPrevData' = transitionPrevData,
    transitionNextData' = transitionNextData,
    listeners' = listeners,
    gone' = gone,
    lastFrom' = lastFrom,
    lastTo' = lastTo,
    liveNotified' = liveNotified,
    sentToStopped' = sentToStopped,
    currentSent' = currentSent,
    tickLast' = false,
    stayLast' = false,
    stash' = stash,
    mailbox' = mailbox,
    deliveredWork' = deliveredWork,
    deliveredInOldState' = deliveredInOldState,
    lastAction' = StopListener,
  }

  action processNotice = all {
    pending.size() > 0,
    listeners' = listeners.exclude(pending),
    gone' = gone.union(pending),
    pending' = Set(),
    state' = state,
    stateData' = stateData,
    nextStateData' = nextStateData,
    transitionPrevData' = transitionPrevData,
    transitionNextData' = transitionNextData,
    lastFrom' = lastFrom,
    lastTo' = lastTo,
    liveNotified' = liveNotified,
    sentToStopped' = sentToStopped,
    currentSent' = currentSent.exclude(pending),
    tickLast' = false,
    stayLast' = false,
    stash' = stash,
    mailbox' = mailbox,
    deliveredWork' = deliveredWork,
    deliveredInOldState' = deliveredInOldState,
    lastAction' = ProcessNotice,
  }

  // A reported transition (goto): onTransition observes previous stateData and
  // nextStateData, listeners receive Transition, and nextStateData is cleared
  // to NoData before returning (FSM.scala:893-899).
  action tick = all {
    mailbox.length() == 0,
    lastFrom' = state,
    lastTo' = 1 - state,
    state' = 1 - state,
    transitionPrevData' = stateData,
    transitionNextData' = 1 - stateData,
    stateData' = 1 - stateData,
    nextStateData' = NoData,
    liveNotified' = listeners.exclude(pending),
    sentToStopped' = listeners.intersect(pending),
    listeners' = listeners,
    pending' = pending,
    gone' = gone,
    currentSent' = currentSent,
    tickLast' = true,
    stayLast' = false,
    stash' = stash,
    mailbox' = mailbox,
    deliveredWork' = deliveredWork,
    deliveredInOldState' = deliveredInOldState,
    lastAction' = Tick,
  }

  // FSMTransitionSpec.scala:151, FSM.scala:893-899: goto(currentState) still
  // runs onTransition and notifies live listeners with Transition(state, state).
  action gotoSameState = all {
    mailbox.length() == 0,
    lastFrom' = state,
    lastTo' = state,
    state' = state,
    transitionPrevData' = stateData,
    transitionNextData' = 1 - stateData,
    stateData' = 1 - stateData,
    nextStateData' = NoData,
    liveNotified' = listeners.exclude(pending),
    sentToStopped' = listeners.intersect(pending),
    listeners' = listeners,
    pending' = pending,
    gone' = gone,
    currentSent' = currentSent,
    tickLast' = true,
    stayLast' = false,
    stash' = stash,
    mailbox' = mailbox,
    deliveredWork' = deliveredWork,
    deliveredInOldState' = deliveredInOldState,
    lastAction' = GotoSameState,
  }

  // A stay: no notice is sent and onTransition does not run (F1).
  action stay = all {
    mailbox.length() == 0,
    liveNotified' = Set(),
    sentToStopped' = Set(),
    state' = state,
    stateData' = stateData,
    nextStateData' = NoData,
    transitionPrevData' = transitionPrevData,
    transitionNextData' = transitionNextData,
    listeners' = listeners,
    pending' = pending,
    gone' = gone,
    lastFrom' = lastFrom,
    lastTo' = lastTo,
    currentSent' = currentSent,
    tickLast' = false,
    stayLast' = true,
    stash' = stash,
    mailbox' = mailbox,
    deliveredWork' = deliveredWork,
    deliveredInOldState' = deliveredInOldState,
    lastAction' = Stay,
  }

  // AbstractFSMWithStashActorTest.java:50-51: in start state (0), stash() + stay().
  action stashWork = all {
    state == 0,
    mailbox.length() == 0,
    stash.length() < 2,
    stash' = stash.append(stash.length() + 1),
    liveNotified' = Set(),
    sentToStopped' = Set(),
    state' = state,
    stateData' = stateData,
    nextStateData' = NoData,
    transitionPrevData' = transitionPrevData,
    transitionNextData' = transitionNextData,
    listeners' = listeners,
    pending' = pending,
    gone' = gone,
    lastFrom' = lastFrom,
    lastTo' = lastTo,
    currentSent' = currentSent,
    tickLast' = false,
    stayLast' = true,
    mailbox' = mailbox,
    deliveredWork' = deliveredWork,
    deliveredInOldState' = deliveredInOldState,
    lastAction' = StashWork,
  }

  // AbstractFSMWithStashActorTest.java:47-48: in start state (0), unstashAll() + goto(1).
  // Stashed messages are prepended to the mailbox and delivered in state 1.
  action unstashAndGoto = all {
    state == 0,
    stash.length() > 0,
    pending == Set(),
    lastFrom' = 0,
    lastTo' = 1,
    state' = 1,
    transitionPrevData' = stateData,
    transitionNextData' = 1 - stateData,
    stateData' = 1 - stateData,
    nextStateData' = NoData,
    liveNotified' = listeners.exclude(pending),
    sentToStopped' = listeners.intersect(pending),
    listeners' = listeners,
    pending' = pending,
    gone' = gone,
    currentSent' = currentSent,
    tickLast' = true,
    stayLast' = false,
    mailbox' = stash.concat(mailbox),
    stash' = List(),
    deliveredWork' = deliveredWork,
    deliveredInOldState' = deliveredInOldState,
    lastAction' = UnstashAndGoto,
  }

  // Delivers the head unstashed message from the mailbox in the current state.
  action deliverUnstashed = all {
    mailbox.length() > 0,
    mailbox' = mailbox.tail(),
    deliveredWork' = if (state == 1) deliveredWork.append(mailbox.head()) else deliveredWork,
    deliveredInOldState' = if (state == 0) true else deliveredInOldState,
    state' = state,
    stateData' = stateData,
    nextStateData' = nextStateData,
    transitionPrevData' = transitionPrevData,
    transitionNextData' = transitionNextData,
    listeners' = listeners,
    pending' = pending,
    gone' = gone,
    lastFrom' = lastFrom,
    lastTo' = lastTo,
    liveNotified' = liveNotified,
    sentToStopped' = sentToStopped,
    currentSent' = currentSent,
    tickLast' = false,
    stayLast' = false,
    stash' = stash,
    lastAction' = DeliverUnstashed,
  }

  // Defect 1: notifies listeners on stay as well.
  action stayBugNotifies = all {
    lastFrom' = state,
    lastTo' = state,
    liveNotified' = listeners.exclude(pending),
    sentToStopped' = listeners.intersect(pending),
    state' = state,
    stateData' = stateData,
    nextStateData' = nextStateData,
    transitionPrevData' = transitionPrevData,
    transitionNextData' = transitionNextData,
    listeners' = listeners,
    pending' = pending,
    gone' = gone,
    currentSent' = currentSent,
    tickLast' = false,
    stayLast' = true,
    stash' = stash,
    mailbox' = mailbox,
    deliveredWork' = deliveredWork,
    deliveredInOldState' = deliveredInOldState,
    lastAction' = Stay,
  }

  // Defect 2: never removes a stopped listener on processNotice.
  action processNoticeBugKeeps = all {
    pending.size() > 0,
    gone' = gone.union(pending),
    pending' = Set(),
    listeners' = listeners,
    state' = state,
    stateData' = stateData,
    nextStateData' = nextStateData,
    transitionPrevData' = transitionPrevData,
    transitionNextData' = transitionNextData,
    lastFrom' = lastFrom,
    lastTo' = lastTo,
    liveNotified' = liveNotified,
    sentToStopped' = sentToStopped,
    currentSent' = currentSent,
    tickLast' = false,
    stayLast' = false,
    stash' = stash,
    mailbox' = mailbox,
    deliveredWork' = deliveredWork,
    deliveredInOldState' = deliveredInOldState,
    lastAction' = ProcessNotice,
  }

  // Defect 3 (#1546): leaks nextStateData after transition instead of clearing to NoData.
  action tickBugLeaksNextData = all {
    mailbox.length() == 0,
    lastFrom' = state,
    lastTo' = 1 - state,
    state' = 1 - state,
    transitionPrevData' = stateData,
    transitionNextData' = 1 - stateData,
    stateData' = 1 - stateData,
    nextStateData' = SomeData({ value: 1 - stateData }),
    liveNotified' = listeners.exclude(pending),
    sentToStopped' = listeners.intersect(pending),
    listeners' = listeners,
    pending' = pending,
    gone' = gone,
    currentSent' = currentSent,
    tickLast' = true,
    stayLast' = false,
    stash' = stash,
    mailbox' = mailbox,
    deliveredWork' = deliveredWork,
    deliveredInOldState' = deliveredInOldState,
    lastAction' = Tick,
  }

  // Defect 4 (#1546): processes unstashed messages in old state (0) before switching to state 1.
  action unstashBugOldState = all {
    state == 0,
    stash.length() > 0,
    lastFrom' = 0,
    lastTo' = 1,
    state' = 1,
    transitionPrevData' = stateData,
    transitionNextData' = 1 - stateData,
    stateData' = 1 - stateData,
    nextStateData' = NoData,
    liveNotified' = listeners.exclude(pending),
    sentToStopped' = listeners.intersect(pending),
    listeners' = listeners,
    pending' = pending,
    gone' = gone,
    currentSent' = currentSent,
    tickLast' = true,
    stayLast' = false,
    mailbox' = mailbox,
    stash' = List(),
    deliveredWork' = deliveredWork,
    deliveredInOldState' = true,
    lastAction' = UnstashAndGoto,
  }

  // Defect 5 (#1857): re-subscribing after unsubscribe omits CurrentState.
  action subscribeBugNoCurrent(l: int): bool = all {
    mailbox.length() == 0,
    listeners' = listeners.union(Set(l)),
    pending' = if (gone.contains(l)) pending.union(Set(l)) else pending,
    currentSent' = currentSent,
    state' = state,
    stateData' = stateData,
    nextStateData' = nextStateData,
    transitionPrevData' = transitionPrevData,
    transitionNextData' = transitionNextData,
    gone' = gone,
    lastFrom' = lastFrom,
    lastTo' = lastTo,
    liveNotified' = liveNotified,
    sentToStopped' = sentToStopped,
    tickLast' = false,
    stayLast' = false,
    stash' = stash,
    mailbox' = mailbox,
    deliveredWork' = deliveredWork,
    deliveredInOldState' = deliveredInOldState,
    lastAction' = Subscribe,
  }

  // Defect 6 (#1856): goto(currentState) skips notifying listeners.
  action gotoSameStateBugOmitsNotice = all {
    mailbox.length() == 0,
    lastFrom' = state,
    lastTo' = state,
    state' = state,
    transitionPrevData' = stateData,
    transitionNextData' = 1 - stateData,
    stateData' = 1 - stateData,
    nextStateData' = NoData,
    liveNotified' = Set(),
    sentToStopped' = Set(),
    listeners' = listeners,
    pending' = pending,
    gone' = gone,
    currentSent' = currentSent,
    tickLast' = true,
    stayLast' = false,
    stash' = stash,
    mailbox' = mailbox,
    deliveredWork' = deliveredWork,
    deliveredInOldState' = deliveredInOldState,
    lastAction' = GotoSameState,
  }

  // The listener is a nondet pick so that an `--mbt` trace names it
  // (`mbt::nondetPicks`).
  action step = {
    nondet l = allListeners.oneOf()
    any {
      init,
      subscribe(l),
      unsubscribe(l),
      stopListener(l),
      processNotice,
      tick,
      gotoSameState,
      stay,
      stashWork,
      unstashAndGoto,
      deliverUnstashed,
    }
  }

  // F2/F4: a reported transition reaches exactly the live listeners.
  val notifiedAreLiveListeners = tickLast implies liveNotified == listeners.exclude(pending)
  val stayNotifiesNobody = stayLast implies liveNotified == Set()
  // F5 (restated): once the notice is processed the stopped listener
  // is out of the set, and a stopped listener never counts as live.
  val stoppedAreOutAfterNotice = gone.intersect(listeners) == Set() or pending != Set()
  val noLiveDeliveryToStopped = tickLast implies liveNotified.intersect(gone) == Set()
  // F4 (#1857): every live subscribe (including re-subscribe after unsubscribe)
  // is answered with CurrentState.
  val subscribeAnswersCurrent =
    listeners.exclude(gone).exclude(pending).intersect(currentSent) == listeners.exclude(gone).exclude(pending)
  // #1546: nextStateData is cleared after every transition (FSMTransitionSpec.scala:180).
  val nextStateDataClearedAfterTransition = nextStateData == NoData
  // #1546: onTransition observed previous and next stateData (FSMTransitionSpec.scala:143).
  val onTransitionSawPrevAndNextData =
    tickLast implies (transitionPrevData != transitionNextData and transitionNextData == stateData)
  // #1546: unstashed messages are processed in the new state (AbstractFSMWithStashActorTest.java:73).
  val unstashedDeliveredInNewState = not(deliveredInOldState)
  // Pending unstashed messages exist only in the target state (1).
  val pendingUnstashedOnlyInNewState = mailbox.length() > 0 implies state == 1

  val invariant = notifiedAreLiveListeners
    and stayNotifiesNobody
    and stoppedAreOutAfterNotice
    and noLiveDeliveryToStopped
    and subscribeAnswersCurrent
    and nextStateDataClearedAfterTransition
    and onTransitionSawPrevAndNextData
    and unstashedDeliveredInNewState
    and pendingUnstashedOnlyInNewState

  // Action reachability witnesses.
  val subscribed = lastAction == Subscribe
  val unsubscribed = lastAction == Unsubscribe
  val stoppedListener = lastAction == StopListener
  val processedNotice = lastAction == ProcessNotice
  val ticked = lastAction == Tick
  val wentToSameState = lastAction == GotoSameState
  val stayed = lastAction == Stay
  val stashedWork = lastAction == StashWork
  val unstashedAndWent = lastAction == UnstashAndGoto
  val deliveredUnstashedWork = lastAction == DeliverUnstashed

  run stopThenTickThenProcessTest =
    init
      .then(subscribe(1))
      .then(stopListener(1))
      .then(tick)
      .expect(liveNotified == Set() and sentToStopped == Set(1) and invariant)
      .then(processNotice)
      .expect(listeners == Set() and gone == Set(1) and invariant)

  run stayDoesNotNotifyTest =
    init
      .then(subscribe(1))
      .then(stay)
      .expect(liveNotified == Set() and lastFrom == 0 and lastTo == 0 and invariant)

  run subscribeStoppedListenerTest =
    init
      .then(subscribe(1))
      .then(stopListener(1))
      .then(processNotice)
      .then(subscribe(1))
      .expect(listeners == Set(1) and pending == Set(1) and invariant)
      .then(tick)
      .expect(liveNotified == Set() and sentToStopped == Set(1) and invariant)
      .then(processNotice)
      .expect(listeners == Set() and pending == Set() and invariant)

  // FSMTransitionSpec.scala:143 & 180: onTransition sees (prev, next) and nextStateData clears.
  run nextStateDataLifecycleTest =
    init
      .expect(stateData == 0 and nextStateData == NoData and invariant)
      .then(tick)
      .expect(
        state == 1
          and stateData == 1
          and transitionPrevData == 0
          and transitionNextData == 1
          and nextStateData == NoData
          and invariant
      )
      .then(stay)
      .expect(state == 1 and stateData == 1 and nextStateData == NoData and invariant)

  // AbstractFSMWithStashActorTest.java:73: stash in state 0, unstashAll + goto(1), deliver FIFO in state 1.
  run stashAndUnstashAllOnTransitionTest =
    init
      .then(stashWork)
      .expect(stashedWork and state == 0 and stash == List(1) and invariant)
      .then(stashWork)
      .expect(stashedWork and state == 0 and stash == List(1, 2) and invariant)
      .then(unstashAndGoto)
      .expect(
        unstashedAndWent
          and state == 1
          and stash == List()
          and mailbox == List(1, 2)
          and nextStateData == NoData
          and invariant
      )
      .then(deliverUnstashed)
      .expect(deliveredUnstashedWork and deliveredWork == List(1) and mailbox == List(2) and invariant)
      .then(deliverUnstashed)
      .expect(deliveredUnstashedWork and deliveredWork == List(1, 2) and mailbox == List() and invariant)

  run bugStayNotifiesTest =
    init
      .then(subscribe(1))
      .then(stayBugNotifies)
      .expect(not(stayNotifiesNobody) and not(invariant))

  run bugKeepsStoppedListenerTest =
    init
      .then(subscribe(1))
      .then(stopListener(1))
      .then(processNoticeBugKeeps)
      .expect(not(stoppedAreOutAfterNotice) and not(invariant))

  run bugNextStateDataLeakTest =
    init
      .then(tickBugLeaksNextData)
      .expect(not(nextStateDataClearedAfterTransition) and not(invariant))

  run bugUnstashInOldStateTest =
    init
      .then(stashWork)
      .then(unstashBugOldState)
      .expect(not(unstashedDeliveredInNewState) and not(invariant))

  run resubscribeSendsCurrentStateTest =
    init
      .then(subscribe(1))
      .then(unsubscribe(1))
      .expect(listeners == Set() and currentSent == Set() and invariant)
      .then(subscribe(1))
      .expect(listeners == Set(1) and currentSent == Set(1) and invariant)

  run gotoSameStateNotifiesListenersTest =
    init
      .then(subscribe(1))
      .then(gotoSameState)
      .expect(wentToSameState and lastFrom == 0 and lastTo == 0 and liveNotified == Set(1) and invariant)

  run bugResubscribeOmitsCurrentStateTest =
    init
      .then(subscribe(1))
      .then(unsubscribe(1))
      .then(subscribeBugNoCurrent(1))
      .expect(not(subscribeAnswersCurrent) and not(invariant))

  run bugGotoSameStateOmitsNoticeTest =
    init
      .then(subscribe(1))
      .then(gotoSameStateBugOmitsNotice)
      .expect(not(notifiedAreLiveListeners) and not(invariant))
}
