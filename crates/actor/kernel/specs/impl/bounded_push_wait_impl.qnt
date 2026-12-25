// spec-kind: impl
// Pekko v2.0.0: BoundedMailbox.MessageQueue is a LinkedBlockingQueue whose
// enqueue offers the envelope for pushTimeOut and, when the offer times out,
// tells DeadLetter(msg, sender, receiver) to deadLetters on the sender's
// thread (dispatch/Mailbox.scala:581-595, 729-750). The default `bounded`
// mailbox waits 10s (reference.conf:689-694).
//
// fraktor keeps "closed" in the mailbox's gate, not in the queue (design of
// #234, section 3.2). A sender looks at the closed bit and offers inside the
// gate. When the queue is full it leaves the gate and waits for room outside
// it (Gap, then Blocked), so that the closer and the consumer are never held
// up by a waiting sender. A sender that wakes goes through the gate again and
// looks at both "closed" and "room" (section 11.8 L2). Closing drains the queue
// inside the gate and wakes every waiting sender.
//
// Since #2325 a sender of a mailbox with a settled queue of its own offers
// without the gate: it announces itself, looks at the closed bit, pushes and
// retires, and the close waits for every announced sender before it drains
// (mailbox_send_admission.qnt). An offer is still one step against a close,
// as this model takes it.
//
// `epoch` counts the wake-ups: a dequeue and a close each wake every blocked
// sender. A blocked sender remembers the epoch it blocked at. Woken, or at the
// end of one sleep, it goes back to the gate and offers again; if the room it
// was woken for is gone, the gate sends it out to wait once more. Time is
// abstracted: a sender that finds no room outside the gate may find its push
// time-out used up, and its envelope goes to dead letters. As in
// `LinkedBlockingQueue.offer`, room comes before the time-out.
//
// Each sender sends one envelope, named after the sender.
module bounded_push_wait {
  pure val Cap = 1
  pure val Senders = Set("a", "b", "c")

  // LateEnqueue: a woken sender offers again without looking at the closed bit.
  // CloseNoWake: closing drains the queue but wakes no waiting sender.
  // ImmediateWaits: pushTimeOut = 0 wrongly blocks when full.
  // InfiniteTimesOut: negative pushTimeOut wrongly times out when full.
  // SwapsDurationFields: converting a positive duration swaps its seconds and nanoseconds.
  type Mode = Normal | LateEnqueue | CloseNoWake | ImmediateWaits | InfiniteTimesOut | SwapsDurationFields
  type TimeoutKind = Immediate | Finite | Infinite
  type OptTimeout = NoneTimeout | SomeTimeout(TimeoutKind)
  type Duration = { secs: int, nanos: int }
  type DurationConversion = ImmediateDuration | FiniteDuration(Duration)

  // Mirrors `PushTimeout::from_signed_nanos` (reference.conf:689-694).
  pure def fromSignedNanos(nanos: int): TimeoutKind =
    if (nanos < 0) Infinite
    else if (nanos == 0) Immediate
    else Finite

  // Pekko v2.0.0 passes pushTimeOut to the timed offer
  // (dispatch/Mailbox.scala:581-595, 729-750).
  pure def fromDuration(duration: Duration): DurationConversion =
    if (duration.secs == 0 and duration.nanos == 0) ImmediateDuration
    else FiniteDuration(duration)

  pure def durationTimeoutKind(timeout: DurationConversion): TimeoutKind =
    match timeout {
      | ImmediateDuration => Immediate
      | FiniteDuration(_) => Finite
    }

  pure def convertDuration(mode: Mode, duration: Duration): DurationConversion =
    match fromDuration(duration) {
      | ImmediateDuration => ImmediateDuration
      | FiniteDuration(d) =>
        if (mode == SwapsDurationFields) FiniteDuration({ secs: d.nanos, nanos: d.secs })
        else FiniteDuration(d)
    }

  pure def isImmediate(timeout: TimeoutKind): bool = timeout == Immediate
  pure val zeroPushTimeout: TimeoutKind = Immediate
  pure val infinitePushTimeout: TimeoutKind = Infinite

  // Mirrors `PushTimeout::resolve` (Mailboxes.scala:220-226, reference.conf:694):
  // `bounded-capacity:N` is always Immediate; otherwise explicit wins, then
  // default-mailbox, then Finite (10s default).
  pure def resolvePushTimeout(
    explicit: OptTimeout,
    defaultMailbox: OptTimeout,
    isBoundedCapacityId: bool
  ): TimeoutKind =
    if (isBoundedCapacityId) Immediate
    else match explicit {
      | SomeTimeout(t) => t
      | NoneTimeout => match defaultMailbox {
        | SomeTimeout(t) => t
        | NoneTimeout => Finite
      }
    }
  type Phase = Idle | Gap | Blocked | Retrying | Done
  type Sender = { phase: Phase, epoch: int }
  type State = {
    mode: Mode,
    timeout: TimeoutKind,
    queue: List[str],
    closed: bool,
    epoch: int,
    timedOut: bool,
    senders: str -> Sender,
    delivered: List[str],
    dead: List[str],
  }
  var s: State

  action initWithTimeout(mode: Mode, timeout: TimeoutKind): bool = s' = {
    mode: mode, timeout: timeout, queue: List(), closed: false, epoch: 0, timedOut: false,
    senders: Senders.mapBy(_ => { phase: Idle, epoch: 0 }),
    delivered: List(), dead: List(),
  }

  action initWith(mode: Mode): bool = {
    nondet timeout = Set(Immediate, Finite, Infinite).oneOf()
    initWithTimeout(mode, timeout)
  }

  action init = initWith(Normal)
  action initLateEnqueue = initWith(LateEnqueue)
  action initCloseNoWake = initWith(CloseNoWake)
  action initImmediateWaits = {
    nondet timeout = Set(Immediate).oneOf()
    initWithTimeout(ImmediateWaits, timeout)
  }
  action initInfiniteTimesOut = {
    nondet timeout = Set(Infinite).oneOf()
    initWithTimeout(InfiniteTimesOut, timeout)
  }

  // Check representative normalized durations. Lean covers all normalized inputs.
  val durationConversionPreservesValue =
    convertDuration(s.mode, { secs: 0, nanos: 0 }) == ImmediateDuration
      and Set({ secs: 1, nanos: 0 }, { secs: 0, nanos: 1 }, { secs: 2, nanos: 3 }).forall(input =>
        match convertDuration(s.mode, input) {
          | ImmediateDuration => false
          | FiniteDuration(output) => output.secs == input.secs and output.nanos == input.nanos
        })

  pure def setPhase(st: State, who: str, phase: Phase): State =
    { ...st, senders: st.senders.set(who, { ...st.senders.get(who), phase: phase }) }

  pure def hasRoom(st: State): bool = st.queue.length() < Cap

  pure def looksAtClosed(st: State, who: str): bool =
    st.mode != LateEnqueue or st.senders.get(who).phase == Idle

  // Inside the gate: a closed mailbox turns the envelope away, an open one with
  // room takes it, and a full one sends the sender out to wait.
  pure def offerIn(st: State, who: str): State =
    if (st.closed and looksAtClosed(st, who)) setPhase({ ...st, dead: st.dead.append(who) }, who, Done)
    else if (hasRoom(st)) setPhase({ ...st, queue: st.queue.append(who) }, who, Done)
    else setPhase(st, who, Gap)

  action offer = {
    val ready = Senders.filter(w => s.senders.get(w).phase.in(Set(Idle, Retrying)))
    all {
      ready != Set(),
      nondet who = ready.oneOf()
      s' = offerIn(s, who),
    }
  }

  // Outside the gate, under the queue's own lock: a sender that finds room
  // goes back to the gate at once; otherwise it blocks at the current epoch
  // unless pushTimeOut is Immediate (0s).
  action enterWait = {
    val gap = Senders.filter(w => s.senders.get(w).phase == Gap)
    all {
      gap != Set(),
      hasRoom(s) or s.timeout != Immediate or s.mode == ImmediateWaits,
      nondet who = gap.oneOf()
      s' = if (hasRoom(s)) setPhase(s, who, Retrying)
        else { ...s, senders: s.senders.set(who, { phase: Blocked, epoch: s.epoch }) },
    }
  }

  // A blocked sender that was woken goes back to the gate.
  action wake = {
    val woken = Senders.filter(w => s.senders.get(w).phase == Blocked and s.senders.get(w).epoch != s.epoch)
    all {
      woken != Set(),
      nondet who = woken.oneOf()
      s' = setPhase(s, who, Retrying),
    }
  }

  // One sleep of a blocked sender ends without a wake-up (it is at most a
  // second long, or the push time-out ran out), and the sender goes back to
  // the gate.
  action sleepEnds = {
    val blocked = Senders.filter(w => s.senders.get(w).phase == Blocked)
    all {
      blocked != Set(),
      nondet who = blocked.oneOf()
      s' = setPhase(s, who, Retrying),
    }
  }

  // Outside the gate, a sender that finds no room and whose push time-out is
  // used up (or Immediate) gets its envelope back, and it goes to dead letters.
  // An Infinite push time-out never times out.
  action timeOut = {
    val waiting = Senders.filter(w => s.senders.get(w).phase == Gap)
    all {
      waiting != Set(),
      not(hasRoom(s)),
      s.timeout != Infinite or s.mode == InfiniteTimesOut,
      nondet who = waiting.oneOf()
      s' = setPhase({ ...s, timedOut: true, dead: s.dead.append(who) }, who, Done),
    }
  }

  pure def wakeAll(st: State): State = { ...st, epoch: st.epoch + 1 }

  action dequeue = all {
    s.queue.length() > 0,
    s' = wakeAll({ ...s, queue: s.queue.tail(), delivered: s.delivered.append(s.queue.head()) }),
  }

  pure def closedAndDrained(st: State): State =
    { ...st, closed: true, queue: List(), dead: st.dead.concat(st.queue) }

  action close = all {
    not(s.closed),
    s' = if (s.mode == CloseNoWake) closedAndDrained(s) else wakeAll(closedAndDrained(s)),
  }

  action step = any { offer, enterWait, wake, sleepEnds, timeOut, dequeue, close }

  pure def count(items: List[str], who: str): int =
    items.foldl(0, (n, x) => if (x == who) n + 1 else n)

  pure def placed(st: State, who: str): int =
    count(st.queue, who) + count(st.delivered, who) + count(st.dead, who)

  def blocked(who: str): bool = s.senders.get(who).phase == Blocked
  def notified(who: str): bool = s.senders.get(who).epoch != s.epoch

  val withinCapacity = s.queue.length() <= Cap
  val noLateEnqueue = s.closed implies s.queue == List()
  val noLossNoDuplication = Senders.forall(w =>
    placed(s, w) == (if (s.senders.get(w).phase == Done) 1 else 0))
  val closeWakesWaiters = s.closed implies Senders.forall(w => blocked(w) implies notified(w))
  val roomWakesWaiters = hasRoom(s) implies Senders.forall(w => blocked(w) implies notified(w))
  val immediateNeverBlocks = s.timeout == Immediate implies Senders.forall(w => not(blocked(w)))
  val infiniteNeverTimesOut = s.timeout == Infinite implies not(s.timedOut)
  val invariant = withinCapacity and noLateEnqueue and noLossNoDuplication
    and closeWakesWaiters and roomWakesWaiters and immediateNeverBlocks
    and infiniteNeverTimesOut and durationConversionPreservesValue

  pure def sender(st: State, who: str): Sender = st.senders.get(who)

  action offerBy(who: str): bool = s' = offerIn(s, who)
  action enterWaitBy(who: str): bool = all {
    sender(s, who).phase == Gap,
    s' = if (hasRoom(s)) setPhase(s, who, Retrying)
      else { ...s, senders: s.senders.set(who, { phase: Blocked, epoch: s.epoch }) },
  }
  action wakeBy(who: str): bool = all {
    sender(s, who).phase == Blocked, sender(s, who).epoch != s.epoch,
    s' = setPhase(s, who, Retrying),
  }

  // The consumer makes room while b waits: b is woken and its envelope is taken.
  run roomWakesTheWaiterTest =
    initWithTimeout(Normal, Finite).then(offerBy("a")).then(offerBy("b")).then(enterWaitBy("b")).then(dequeue)
      .then(wakeBy("b")).then(offerBy("b"))
      .expect(invariant and s.queue == List("b") and s.delivered == List("a") and sender(s, "b").phase == Done)

  // Closing wakes b; b looks at the closed bit inside the gate and goes to dead letters.
  run closeWakesTheWaiterTest =
    initWithTimeout(Normal, Finite).then(offerBy("a")).then(offerBy("b")).then(enterWaitBy("b")).then(close)
      .then(wakeBy("b")).then(offerBy("b"))
      .expect(invariant and s.queue == List() and s.dead == List("a", "b"))

  // Woken by a dequeue, c finds the room already taken by a at the gate, and
  // waits again.
  run takenRoomWaitsAgainTest =
    initWithTimeout(Normal, Finite).then(offerBy("b")).then(offerBy("c")).then(enterWaitBy("c")).then(dequeue)
      .then(offerBy("a")).then(wakeBy("c")).then(offerBy("c")).then(enterWaitBy("c"))
      .expect(invariant and sender(s, "c") == { phase: Blocked, epoch: 1 })

  run timedOutSenderIsADeadLetterTest =
    initWithTimeout(Normal, Finite).then(offerBy("a")).then(offerBy("b")).then(timeOut)
      .expect(invariant and s.dead == List("b") and s.queue == List("a"))

  run immediateRefusesWithoutBlockingTest =
    initWithTimeout(Normal, Immediate).then(offerBy("a")).then(offerBy("b")).then(timeOut)
      .expect(invariant and s.dead == List("b") and s.queue == List("a"))

  run infiniteWaitsUntilCloseTest =
    initWithTimeout(Normal, Infinite).then(offerBy("a")).then(offerBy("b")).then(enterWaitBy("b")).then(close)
      .then(wakeBy("b")).then(offerBy("b"))
      .expect(invariant and s.queue == List() and s.dead == List("a", "b") and not(s.timedOut))

  run lateEnqueueBreaksTheGateTest =
    initWithTimeout(LateEnqueue, Finite).then(offerBy("a")).then(offerBy("b")).then(enterWaitBy("b")).then(close)
      .then(wakeBy("b")).then(offerBy("b"))
      .expect(not(noLateEnqueue) and s.queue == List("b"))

  run closeWithoutWakeStrandsTheWaiterTest =
    initWithTimeout(CloseNoWake, Finite).then(offerBy("a")).then(offerBy("b")).then(enterWaitBy("b")).then(close)
      .expect(not(closeWakesWaiters) and blocked("b"))

  run immediateWaitsBreaksInvariantTest =
    initImmediateWaits.then(offerBy("a")).then(offerBy("b")).then(enterWait)
      .expect(not(immediateNeverBlocks) and blocked("b"))

  run infiniteTimesOutBreaksInvariantTest =
    initInfiniteTimesOut.then(offerBy("a")).then(offerBy("b")).then(timeOut)
      .expect(not(infiniteNeverTimesOut) and s.timedOut)

  run swappedDurationFieldsBreakTheValueTest =
    initWithTimeout(SwapsDurationFields, Finite)
      .expect(not(durationConversionPreservesValue) and convertDuration(s.mode, { secs: 2, nanos: 3 }) == FiniteDuration({ secs: 3, nanos: 2 }))

  run pushTimeoutConfigResolutionTest =
    init.expect(
      fromSignedNanos(-1) == Infinite
        and fromSignedNanos(0) == Immediate
        and fromSignedNanos(500) == Finite
        and resolvePushTimeout(SomeTimeout(Infinite), SomeTimeout(Finite), true) == Immediate
        and resolvePushTimeout(SomeTimeout(Immediate), SomeTimeout(Finite), false) == Immediate
        and resolvePushTimeout(NoneTimeout, SomeTimeout(Infinite), false) == Infinite
        and resolvePushTimeout(NoneTimeout, NoneTimeout, false) == Finite
    )

  run pushTimeoutConversionsTest =
    initWithTimeout(Normal, durationTimeoutKind(fromDuration({ secs: 2, nanos: 3 }))).expect(
      durationConversionPreservesValue
        and s.timeout == Finite
        and isImmediate(Immediate)
        and not(isImmediate(Finite))
        and not(isImmediate(Infinite))
        and zeroPushTimeout == Immediate
        and infinitePushTimeout == Infinite
    )
}
