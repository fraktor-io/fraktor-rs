// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// #323: one bounded mailbox, one consumer, finite input and lossless publication.
// The overflow and normal input are fixed by the reproduction. Only system
// message placement and the stop/close boundary vary. IDs model distinct
// sends, independent of payload kind, event classification and addresses.
// A caught hook failure and a caught throwing subscriber are abstracted to
// flags. Open unwind drops the remaining taken batch (matching Pekko
// Mailbox.scala:305-318) while leaving newer arrivals queued for the next run;
// closed unwind drops the remaining cleanup items and acquired tail without
// restoring them to the closed queue.
//
// Pekko v2.0.0:
// - `actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:303-370`
// - `actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:542-555`
module mailbox_close_drain {
  import mailbox_close_drain_rules as contract from "../boundary/mailbox_close_drain_boundary"

  type Mode = Batched | OneAtATime
  type Phase = Open | InStopHook | WaitingForChild | BeforeSeal | Cleanup | Tail | Done | Unwound
  type Placement = Initial | DuringHook | AfterSeal
  type Message = {
    id: str,
    origin: Placement,
  }
  type State = {
    mode: Mode,
    phase: Phase,
    waitsForChild: bool,
    hookFailed: bool,
    subscriberFailed: bool,
    openUnwound: bool,
    closedSendPhase: Phase,
    queue: List[Message],
    batch: List[Message],
    sealedQueue: List[Message],
    pendingNormal: List[str],
    handled: List[Message],
    routed: List[Message],
    discarded: List[Message],
    observed: List[str],
    sent: Set[Message],
  }
  var s: State
  var seen: contract::Contract

  pure def msg(id: str, origin: Placement): Message = { id: id, origin: origin }
  pure val stop = msg("stop", Initial)
  pure val batch1 = msg("batch1", Initial)
  pure val batch2 = msg("batch2", Initial)
  pure val batchStop = msg("batchStop", Initial)
  pure val queued1 = msg("queued1", DuringHook)
  pure val queued2 = msg("queued2", DuringHook)
  pure val closed = msg("closed", AfterSeal)
  pure val childDone = msg("childDone", Initial)
  pure val fault = msg("fault", Initial)
  pure val normal = List("c", "late1", "late2")
  pure val overflow = List("b", "a")

  pure def count(messages: List[Message], message: Message): int =
    messages.select(candidate => candidate == message).length()

  pure def orderOf(id: str): int =
    if (id.in(Set("a", "b"))) 0
    else if (id.in(Set("queued1", "queued2"))) 1
    else if (id.in(Set("c", "late1", "late2"))) 2
    else 3

  pure def preservesPrefix(observed: List[str], expected: List[str]): bool =
    observed.length() <= expected.length() and observed == expected.slice(0, observed.length())

  pure def locationsOf(st: State): List[Message] =
    st.queue.concat(st.batch).concat(st.sealedQueue).concat(st.handled).concat(st.routed).concat(st.discarded)

  pure def systemMessagesExactlyOnceIn(st: State): bool = {
    val locs = locationsOf(st)
    st.sent.forall(message => count(locs, message) == 1)
      and locs.foldl(Set(), (acc, message) => acc.union(Set(message))) == st.sent
      and st.observed.select(id => st.sent.exists(message => message.id == id)) ==
        st.routed.foldl(List(), (ids, message) => ids.append(message.id))
  }

  pure def placementOrderIn(st: State): bool = {
    val runObs = st.observed.select(id => id != "closed")
    runObs.indices().forall(i => runObs.indices().forall(j =>
      i < j implies orderOf(runObs.nth(i)) <= orderOf(runObs.nth(j))))
  }

  pure def noInvocationAfterSealIn(st: State): bool =
    st.phase.in(Set(Cleanup, Tail, Done, Unwound)) implies {
      count(st.handled, stop) == 1 and
      st.handled == (
        if (st.waitsForChild) List(stop, batch1, childDone)
        else if (st.sent.contains(fault)) List(fault, stop)
        else List(stop)
      )
    }

  pure def closedUnwindDisciplineIn(st: State): bool = and {
    (st.phase != Unwound and not(st.openUnwound)) implies (st.discarded == List()),
    (st.phase == Unwound) implies and {
      st.queue == List(),
      st.batch == List(),
      st.sealedQueue == List(),
      st.pendingNormal == List(),
    },
  }

  pure def track(c: contract::Contract, st: State): contract::Contract =
    contract::observe(
      c,
      not(systemMessagesExactlyOnceIn(st)),
      not(placementOrderIn(st)),
      not(noInvocationAfterSealIn(st)),
      not(closedUnwindDisciplineIn(st)),
    )

  action setState(after: State): bool = all {
    s' = after,
    seen' = track(seen, after),
  }

  pure def takeSystemBatch(st: State): State =
    if (st.mode == Batched) { ...st, batch: st.queue, queue: List() }
    else { ...st, batch: List(st.queue.head()), queue: st.queue.tail() }

  action start(mode: Mode, waitsForChild: bool, input: List[Message]): bool = {
    val initial = {
      mode: mode, phase: Open, waitsForChild: waitsForChild, hookFailed: false,
      subscriberFailed: false, openUnwound: false, closedSendPhase: Open,
      queue: input, batch: List(), sealedQueue: List(),
      pendingNormal: normal, handled: List(), routed: List(), discarded: List(), observed: List(),
      sent: input.foldl(Set(), (acc, message) => acc.union(Set(message))),
    }
    all {
      s' = initial,
      seen' = contract::fresh,
    }
  }

  action baseline = start(Batched, false, List(stop, batch1))
  action noTail = start(Batched, false, List(stop))
  action init = start(Batched, false, List(stop, batch1, batch2, batchStop))
  action current = start(OneAtATime, false, List(stop, batch1))
  action withChild = start(Batched, true, List(stop, batch1))
  action withOpenUnwind = start(Batched, false, List(fault, batch1, batch2))

  action drain = all {
    s.phase.in(Set(Open, WaitingForChild)),
    s.batch.length() == 0,
    s.queue.length() > 0,
    setState(takeSystemBatch(s)),
  }

  pure def takeHead(st: State, phase: Phase): State =
    { ...st, phase: phase, handled: st.handled.append(st.batch.head()), batch: st.batch.tail() }

  pure def phaseAfterHandling(st: State, message: Message): Phase =
    if (message == stop) {
      if (st.waitsForChild) WaitingForChild else InStopHook
    } else if (message == childDone) InStopHook else st.phase

  action handle = all {
    s.phase.in(Set(Open, WaitingForChild)),
    s.batch.length() > 0,
    s.batch.head() != fault,
    setState(takeHead(s, phaseAfterHandling(s, s.batch.head()))),
  }

  // The fixture submits the completion and its following message together.
  // They can arrive before the earlier drain finishes.
  action childFinishes = all {
    s.phase == WaitingForChild,
    not(s.sent.contains(childDone)),
    setState({ ...s, queue: s.queue.append(childDone).append(batch2),
      sent: s.sent.union(Set(childDone, batch2)) }),
  }

  pure def enqueue(st: State, message: Message): State =
    { ...st, queue: st.queue.append(message), sent: st.sent.union(Set(message)) }

  action sendDuringFailingInvocation = all {
    s.phase == Open,
    s.batch.length() > 0,
    s.batch.head() == fault,
    not(s.sent.contains(stop)),
    setState({
      ...s,
      queue: s.queue.append(stop).append(batchStop),
      sent: s.sent.union(Set(stop, batchStop)),
    }),
  }

  // An uncaught invocation consumes the attempted item and drops the remaining
  // taken local batch (Mailbox.scala:305-318), leaving newer arrivals on
  // `queue` for the next run of the open mailbox.
  action dropBatchOnOpenUnwind = all {
    s.phase == Open,
    s.batch.length() > 0,
    s.batch.head() == fault,
    setState({
      ...s,
      openUnwound: true,
      handled: s.handled.append(fault),
      discarded: s.discarded.concat(s.batch.tail()),
      batch: List(),
    }),
  }

  action sendBeforeSeal = all {
    s.phase.in(Set(InStopHook, BeforeSeal)),
    not(s.sent.contains(queued2)),
    setState(enqueue(s, if (s.sent.contains(queued1)) queued2 else queued1)),
  }

  action finishHook(failed: bool): bool = all {
    s.phase == InStopHook,
    setState({ ...s, phase: BeforeSeal, hookFailed: failed, observed: s.observed.concat(overflow) }),
  }

  action seal = all {
    s.phase == BeforeSeal,
    setState({ ...s, phase: Cleanup, sealedQueue: s.queue, queue: List() }),
  }

  pure def route(st: State, message: Message): State =
    { ...st, routed: st.routed.append(message), observed: st.observed.append(message.id) }

  action cleanSystem = all {
    s.phase == Cleanup,
    s.sealedQueue.length() > 0,
    setState(route({ ...s, sealedQueue: s.sealedQueue.tail() }, s.sealedQueue.head())),
  }

  action cleanNormal = all {
    s.phase == Cleanup,
    s.sealedQueue.length() == 0,
    s.pendingNormal.length() > 0,
    setState({ ...s, pendingNormal: s.pendingNormal.tail(), observed: s.observed.append(s.pendingNormal.head()) }),
  }

  action finishCleanup = all {
    s.phase == Cleanup,
    s.sealedQueue.length() == 0,
    s.pendingNormal.length() == 0,
    setState({ ...s, phase: Tail }),
  }

  // A fatal unwind after the mailbox has sealed drops remaining cleanup items
  // and the acquired tail without restoring them to the closed queue or
  // entering the tail-routing loop (Mailbox.scala:303-346, mailbox.rs:911-928).
  action unwindAfterSeal = all {
    s.phase == Cleanup,
    setState({
      ...s,
      phase: Unwound,
      batch: List(),
      sealedQueue: List(),
      pendingNormal: List(),
      discarded: s.discarded.concat(s.sealedQueue).concat(s.batch),
    }),
  }

  action routeTail = all {
    s.phase == Tail,
    s.batch.length() > 0,
    setState(route({ ...s, batch: s.batch.tail() }, s.batch.head())),
  }

  // A NonFatal exception from a dead-letter subscriber during tail routing is
  // caught; the loop keeps draining the remaining tail in FIFO order
  // (Mailbox.scala:326-341).
  action routeTailWithThrowingSubscriber = all {
    s.phase == Tail,
    s.batch.length() > 0,
    setState(route({ ...s, batch: s.batch.tail(), subscriberFailed: true }, s.batch.head())),
  }

  action finishRun = all {
    s.phase == Tail,
    s.batch.length() == 0,
    setState({ ...s, phase: Done }),
  }

  // This sends through the closed mailbox, independently of cleanup and the run.
  action sendAfterSeal = all {
    s.phase.in(Set(Cleanup, Tail, Done, Unwound)),
    not(s.sent.contains(closed)),
    setState(route({ ...s, sent: s.sent.union(Set(closed)), closedSendPhase: s.phase }, closed)),
  }

  action step = any {
    drain, handle, childFinishes, sendDuringFailingInvocation, dropBatchOnOpenUnwind,
    sendBeforeSeal, finishHook(false), finishHook(true),
    seal, cleanSystem, cleanNormal, finishCleanup, unwindAfterSeal,
    routeTail, routeTailWithThrowingSubscriber, finishRun, sendAfterSeal,
  }

  // Broken transitions for negative-control tests (#1877). Not connected to `step`.
  action closedUnwindBugRestoresQueue = all {
    s.phase == Cleanup,
    s.batch.length() > 0,
    setState({
      ...s,
      phase: Unwound,
      queue: s.batch.concat(s.queue),
      batch: List(),
      sealedQueue: List(),
      pendingNormal: List(),
      discarded: s.discarded.concat(s.sealedQueue),
    }),
  }

  action routeTailBugAbortsOnSubscriberError = all {
    s.phase == Tail,
    s.batch.length() > 1,
    setState(route({ ...s, phase: Done, batch: s.batch.tail(), subscriberFailed: true }, s.batch.head())),
  }

  action routeTailBugDropsTailOnSubscriberError = all {
    s.phase == Tail,
    s.batch.length() > 1,
    setState(route({ ...s, phase: Done, batch: List(), subscriberFailed: true }, s.batch.head())),
  }

  val locations = locationsOf(s)
  val systemMessagesExactlyOnce = systemMessagesExactlyOnceIn(s)
  val runObserved = s.observed.select(id => id != "closed")
  val placementOrder = placementOrderIn(s)

  val fifoWithinEachPlacement = and {
    preservesPrefix(runObserved.select(id => id.in(Set("a", "b"))), overflow),
    preservesPrefix(runObserved.select(id => id.in(Set("queued1", "queued2"))), List("queued1", "queued2")),
    preservesPrefix(runObserved.select(id => id.in(Set("c", "late1", "late2"))), normal),
    preservesPrefix(runObserved.select(id => id.in(Set("batch1", "batch2", "batchStop"))),
      if (s.waitsForChild) List("batch2")
      else if (s.sent.contains(fault)) List("batchStop")
      else List("batch1", "batch2", "batchStop")),
  }

  val noInvocationAfterSeal = noInvocationAfterSealIn(s)
  val closedUnwindDiscipline = closedUnwindDisciplineIn(s)

  val doneHasPublishedEverything =
    (s.phase == Done) implies and {
      s.queue == List(), s.batch == List(), s.sealedQueue == List(), s.pendingNormal == List(),
      runObserved.select(id => id.in(Set("a", "b", "c", "late1", "late2"))) == overflow.concat(normal),
      s.sent.forall(message => count(s.handled.concat(s.routed).concat(s.discarded), message) == 1),
    }

  invariant contractKept = contract::contractHolds(seen)

  val invariant = and {
    contractKept,
    systemMessagesExactlyOnce, placementOrder, fifoWithinEachPlacement,
    noInvocationAfterSeal, closedUnwindDiscipline, doneHasPublishedEverything,
  }

  val mixedFinished = s.phase == Done and s.sent.contains(queued2) and count(s.routed, batchStop) == 1
  val failedHookFinished = mixedFinished and s.hookFailed
  val subscriberFailedFinished = s.phase == Done and s.subscriberFailed and count(s.routed, batchStop) == 1
  val closedUnwound = s.phase == Unwound and s.discarded.length() > 0
  val closedSendDuringCleanup = s.closedSendPhase == Cleanup and count(s.routed, closed) == 1
  val closedSendDuringTail = s.closedSendPhase == Tail and count(s.routed, closed) == 1
  val closedSendAfterRun = s.closedSendPhase == Done and count(s.routed, closed) == 1
  val finishedWithoutTail = s.phase == Done and s.routed.select(message => message.origin == Initial) == List()
  val waitedBeforeClosing = s.phase == Done and s.handled == List(stop, batch1, childDone)
  val childArrivedWhileEarlierBatchPending =
    s.phase == WaitingForChild and s.batch == List(batch1) and s.queue == List(childDone, batch2)
  val newArrivalRanAfterDroppedBatch =
    s.phase == Done and s.openUnwound and s.sent.contains(batchStop)
      and s.handled == List(fault, stop) and s.discarded == List(batch1, batch2)

  // The repository Quint gate requires runs in each scanned module.
  run sameDrainTest =
    baseline.then(drain).then(handle).then(finishHook(false)).then(seal)
      .then(cleanNormal).then(cleanNormal).then(cleanNormal).then(finishCleanup)
      .then(routeTail).then(finishRun)
      .expect(invariant and s.observed == List("b", "a", "c", "late1", "late2", "batch1"))

  run twoListsAndClosedSendTest =
    init.then(drain).then(handle).then(sendBeforeSeal).then(finishHook(false))
      .then(sendBeforeSeal).then(seal).then(cleanSystem).then(sendAfterSeal).then(cleanSystem)
      .then(cleanNormal).then(cleanNormal).then(cleanNormal).then(finishCleanup)
      .then(routeTail).then(routeTail).then(routeTail).then(finishRun)
      .expect(invariant and s.observed ==
        List("b", "a", "queued1", "closed", "queued2", "c", "late1", "late2", "batch1", "batch2", "batchStop"))

  run nonFatalHookTest =
    baseline.then(drain).then(handle).then(sendBeforeSeal).then(finishHook(true)).then(seal)
      .then(cleanSystem).then(cleanNormal).then(cleanNormal).then(cleanNormal).then(finishCleanup)
      .then(routeTail).then(finishRun)
      .expect(invariant and s.hookFailed and
        s.observed == List("b", "a", "queued1", "c", "late1", "late2", "batch1"))

  run childWaitTest =
    withChild.then(drain).then(handle).then(childFinishes)
      .expect(childArrivedWhileEarlierBatchPending and invariant)
      .then(handle).then(drain).then(handle)
      .then(finishHook(false)).then(seal).then(cleanNormal).then(cleanNormal).then(cleanNormal).then(finishCleanup)
      .then(routeTail).then(finishRun)
      .expect(invariant and waitedBeforeClosing and
        s.observed == List("b", "a", "c", "late1", "late2", "batch2"))

  run currentOrderTest =
    current.then(drain).then(handle).then(finishHook(false)).then(seal).then(cleanSystem)
      .then(cleanNormal).then(cleanNormal).then(cleanNormal).then(finishCleanup).then(finishRun)
      .expect(systemMessagesExactlyOnce and not(placementOrder) and not(invariant) and
        s.observed == List("b", "a", "batch1", "c", "late1", "late2"))

  run openUnwindTest =
    withOpenUnwind.then(drain).then(sendDuringFailingInvocation).then(dropBatchOnOpenUnwind)
      .expect(invariant and s.queue == List(stop, batchStop) and s.batch == List() and
        s.handled == List(fault) and s.discarded == List(batch1, batch2))
      .then(drain).then(handle).then(finishHook(false)).then(seal)
      .then(cleanNormal).then(cleanNormal).then(cleanNormal).then(finishCleanup)
      .then(routeTail).then(finishRun)
      .expect(invariant and newArrivalRanAfterDroppedBatch and
        s.observed == List("b", "a", "c", "late1", "late2", "batchStop"))

  run closedUnwindTest =
    init.then(drain).then(handle).then(sendBeforeSeal).then(finishHook(false)).then(seal)
      .then(cleanSystem).then(unwindAfterSeal)
      .expect(invariant and closedUnwound and
        s.queue == List() and s.batch == List() and
        s.discarded == List(batch1, batch2, batchStop) and
        s.observed == List("b", "a", "queued1"))
      .then(sendAfterSeal)
      .expect(invariant and closedUnwound and
        s.observed == List("b", "a", "queued1", "closed"))

  run throwingSubscriberContinuesTailTest =
    init.then(drain).then(handle).then(finishHook(false)).then(seal)
      .then(cleanNormal).then(cleanNormal).then(cleanNormal).then(finishCleanup)
      .then(routeTailWithThrowingSubscriber).then(routeTail).then(routeTail).then(finishRun)
      .expect(invariant and subscriberFailedFinished and
        s.observed == List("b", "a", "c", "late1", "late2", "batch1", "batch2", "batchStop"))

  run closedUnwindRestoresQueueBugTest =
    init.then(drain).then(handle).then(finishHook(false)).then(seal)
      .then(closedUnwindBugRestoresQueue)
      .expect(not(closedUnwindDiscipline) and not(invariant))

  run throwingSubscriberAbortsTailBugTest =
    init.then(drain).then(handle).then(finishHook(false)).then(seal)
      .then(cleanNormal).then(cleanNormal).then(cleanNormal).then(finishCleanup)
      .then(routeTailBugAbortsOnSubscriberError)
      .expect(not(doneHasPublishedEverything) and not(invariant))

  run throwingSubscriberDropsTailBugTest =
    init.then(drain).then(handle).then(finishHook(false)).then(seal)
      .then(cleanNormal).then(cleanNormal).then(cleanNormal).then(finishCleanup)
      .then(routeTailBugDropsTailOnSubscriberError)
      .expect(not(systemMessagesExactlyOnce) and not(doneHasPublishedEverything) and not(invariant))
}
