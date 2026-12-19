// spec-kind: interface
// Pekko v2.0.0: BoundedQueueBasedMessageQueue.enqueue and
// Mailboxes.onDeadLetterMailboxEnqueue send rejected envelopes to dead letters
// inline. DeadLetterActorRef publishes plain rejected messages as DeadLetter
// and DeadLetterSuppression payloads as SuppressedDeadLetter (ActorRef.scala:688-696, 705-715).
// One mailbox of capacity two, five user messages (plain or DeadLetterSuppression),
// manual draining and a quiescent stop. Each tell is observed when it returns,
// with no other sender or dispatcher running concurrently.
module mailbox_dead_letter_routing {
  type Mode = Normal | DropOverflow | DeferStopped
  type Rejected = { id: int, suppressed: bool }
  type Publication = { id: int, onSender: bool, suppressed: bool }
  type Observation = { handled: List[int], deadLetters: List[Publication], stopped: bool }
  type State = {
    mode: Mode,
    nextId: int,
    queued: List[int],
    overflowed: List[Rejected],
    refused: List[Rejected],
    deferred: List[Rejected],
    observed: Observation,
  }
  var s: State

  pure val Capacity = 2
  pure val MaxTells = 5

  action initWith(mode: Mode): bool = s' = {
    mode: mode, nextId: 0, queued: List(), overflowed: List(), refused: List(), deferred: List(),
    observed: { handled: List(), deadLetters: List(), stopped: false },
  }

  action init = initWith(Normal)
  action initDropOverflow = initWith(DropOverflow)
  action initDeferStopped = initWith(DeferStopped)

  pure def canTell(st: State): bool = st.nextId < MaxTells

  pure def accept(st: State): State =
    { ...st, nextId: st.nextId + 1, queued: st.queued.append(st.nextId) }

  action tellAccepted = all {
    canTell(s), not(s.observed.stopped), s.queued.length() < Capacity,
    s' = accept(s),
  }

  pure def publish(st: State, id: int, suppressed: bool): State = {
    ...st,
    observed: {
      ...st.observed,
      deadLetters: st.observed.deadLetters.append({ id: id, onSender: true, suppressed: suppressed }),
    },
  }

  pure def overflow(st: State, suppressed: bool): State = {
    val entry = { id: st.nextId, suppressed: suppressed }
    val rejected = { ...st, nextId: st.nextId + 1, overflowed: st.overflowed.append(entry) }
    if (st.mode == DropOverflow) rejected else publish(rejected, st.nextId, suppressed)
  }

  action tellOverflow = all {
    canTell(s), not(s.observed.stopped), s.queued.length() == Capacity,
    s' = overflow(s, false),
  }

  action tellOverflowSuppressed = all {
    canTell(s), not(s.observed.stopped), s.queued.length() == Capacity,
    s' = overflow(s, true),
  }

  pure def refuse(st: State, suppressed: bool): State = {
    val entry = { id: st.nextId, suppressed: suppressed }
    val rejected = { ...st, nextId: st.nextId + 1, refused: st.refused.append(entry) }
    if (st.mode == DeferStopped) { ...rejected, deferred: st.deferred.append(entry) }
    else publish(rejected, st.nextId, suppressed)
  }

  action tellStopped = all {
    canTell(s), s.observed.stopped,
    s' = refuse(s, false),
  }

  action tellStoppedSuppressed = all {
    canTell(s), s.observed.stopped,
    s' = refuse(s, true),
  }

  pure def publications(items: List[Rejected], onSender: bool): List[Publication] =
    items.foldl(List(), (letters, entry) =>
      letters.append({ id: entry.id, onSender: onSender, suppressed: entry.suppressed }))

  pure def dispatch(st: State): State = {
    ...st, queued: List(), deferred: List(), observed: {
      ...st.observed,
      handled: st.observed.handled.concat(st.queued),
      deadLetters: st.observed.deadLetters.concat(publications(st.deferred, false)),
    },
  }

  action drain = all {
    s.queued.length() > 0 or s.deferred.length() > 0,
    s' = dispatch(s),
  }

  action stop = all {
    not(s.observed.stopped), s.queued.length() == 0,
    s' = { ...s, observed: { ...s.observed, stopped: true } },
  }

  action step = any {
    tellAccepted,
    tellOverflow,
    tellOverflowSuppressed,
    tellStopped,
    tellStoppedSuppressed,
    drain,
    stop,
  }

  // Broken transitions not connected to `step`, kept as negative controls.
  action tellOverflowSuppressedBugAsDeadLetter = all {
    canTell(s), not(s.observed.stopped), s.queued.length() == Capacity,
    val rejected = {
      ...s,
      nextId: s.nextId + 1,
      overflowed: s.overflowed.append({ id: s.nextId, suppressed: true }),
    }
    s' = publish(rejected, s.nextId, false),
  }

  action tellStoppedSuppressedBugAsDeadLetter = all {
    canTell(s), s.observed.stopped,
    val rejected = {
      ...s,
      nextId: s.nextId + 1,
      refused: s.refused.append({ id: s.nextId, suppressed: true }),
    }
    s' = publish(rejected, s.nextId, false),
  }

  action tellOverflowPlainBugAsSuppressed = all {
    canTell(s), not(s.observed.stopped), s.queued.length() == Capacity,
    val rejected = {
      ...s,
      nextId: s.nextId + 1,
      overflowed: s.overflowed.append({ id: s.nextId, suppressed: false }),
    }
    s' = publish(rejected, s.nextId, true),
  }

  action tellOverflowSuppressedBugDropped = all {
    canTell(s), not(s.observed.stopped), s.queued.length() == Capacity,
    s' = {
      ...s,
      nextId: s.nextId + 1,
      overflowed: s.overflowed.append({ id: s.nextId, suppressed: true }),
    },
  }

  val rejectedOnSender =
    s.observed.deadLetters == publications(s.overflowed.concat(s.refused), true)

  val suppressedRoutedAsSuppressedDeadLetter =
    s.observed.deadLetters.indices().forall(i => {
      val expected = s.overflowed.concat(s.refused)
      i < expected.length() and s.observed.deadLetters[i].suppressed == expected[i].suppressed
    })

  val accountedFor = s.queued.concat(s.observed.handled)
    .concat(s.observed.deadLetters.foldl(List(), (ids, letter) => ids.append(letter.id)))
  val eachTellAccountedFor =
    accountedFor.length() == s.nextId and
      accountedFor.foldl(Set(), (ids, id) => ids.union(Set(id))) == 0.to(MaxTells - 1).filter(id => id < s.nextId)

  val invariant =
    s.queued.length() <= Capacity and
      eachTellAccountedFor and
      rejectedOnSender and
      suppressedRoutedAsSuppressedDeadLetter

  val acceptedTellTaken = s.queued.length() > 0
  val overflowTellTaken = s.overflowed.length() > 0
  val overflowSuppressedTellTaken = s.overflowed.select(entry => entry.suppressed).length() > 0
  val stoppedTellTaken = s.refused.length() > 0
  val stoppedSuppressedTellTaken = s.refused.select(entry => entry.suppressed).length() > 0
  val drainTaken = s.observed.handled.length() > 0
  val stopTaken = s.observed.stopped

  run overflowAndRecoveryTest =
    init.then(tellAccepted).then(tellAccepted).then(tellOverflow).then(tellOverflow)
      .then(drain).then(tellAccepted).then(drain)
      .expect(invariant and s.observed.handled == List(0, 1, 4))

  run suppressedOverflowAndRecoveryTest =
    init.then(tellAccepted).then(tellAccepted).then(tellOverflowSuppressed).then(tellOverflow)
      .then(drain).then(tellAccepted).then(drain)
      .expect(
        invariant and
          s.observed.handled == List(0, 1, 4) and
          s.observed.deadLetters == List(
            { id: 2, onSender: true, suppressed: true },
            { id: 3, onSender: true, suppressed: false }
          )
      )

  run tellAfterStopTest =
    init.then(stop).then(tellStopped).then(tellStopped).expect(invariant)

  run suppressedTellAfterStopTest =
    init.then(stop).then(tellStoppedSuppressed).then(tellStopped)
      .expect(
        invariant and
          s.observed.deadLetters == List(
            { id: 0, onSender: true, suppressed: true },
            { id: 1, onSender: true, suppressed: false }
          )
      )

  run droppedOverflowTest =
    initDropOverflow.then(tellAccepted).then(tellAccepted).then(tellOverflow)
      .expect(not(rejectedOnSender) and not(invariant) and s.observed.deadLetters == List())

  run deferredStoppedTellTest =
    initDeferStopped.then(stop).then(tellStopped)
      .expect(not(rejectedOnSender) and not(invariant) and s.observed.deadLetters == List())
      .then(drain)
      .expect(
        not(rejectedOnSender) and
          not(invariant) and
          s.observed.deadLetters == publications(List({ id: 0, suppressed: false }), false)
      )

  run suppressedOverflowAsDeadLetterFailsTest =
    init.then(tellAccepted).then(tellAccepted).then(tellOverflowSuppressedBugAsDeadLetter)
      .expect(
        not(suppressedRoutedAsSuppressedDeadLetter) and
          not(rejectedOnSender) and
          not(invariant) and
          s.observed.deadLetters == List({ id: 2, onSender: true, suppressed: false })
      )

  run suppressedStoppedAsDeadLetterFailsTest =
    init.then(stop).then(tellStoppedSuppressedBugAsDeadLetter)
      .expect(
        not(suppressedRoutedAsSuppressedDeadLetter) and
          not(rejectedOnSender) and
          not(invariant) and
          s.observed.deadLetters == List({ id: 0, onSender: true, suppressed: false })
      )

  run plainOverflowAsSuppressedFailsTest =
    init.then(tellAccepted).then(tellAccepted).then(tellOverflowPlainBugAsSuppressed)
      .expect(
        not(suppressedRoutedAsSuppressedDeadLetter) and
          not(rejectedOnSender) and
          not(invariant) and
          s.observed.deadLetters == List({ id: 2, onSender: true, suppressed: true })
      )

  run suppressedOverflowDroppedFailsTest =
    init.then(tellAccepted).then(tellAccepted).then(tellOverflowSuppressedBugDropped)
      .expect(
        not(eachTellAccountedFor) and
          not(rejectedOnSender) and
          not(invariant) and
          s.observed.deadLetters == List()
      )
}
