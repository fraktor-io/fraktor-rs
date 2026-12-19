// spec-kind: interface
// bounded_stash (crates/fraktor-actor-kernel/src/kernel/actor, the bounded
// stash of #192: ActorContext::try_stash / unstash_all and the
// executor's dead letter paths).
//
// Messages carry consecutive ids in arrival order. `queued` is the
// mailbox content for the one actor (oldest first), `stashed` the
// stash (oldest first), `dead` the dead letters with their publication indices,
// and `handled` the messages the actor processed. The capacities are
// one fixed instance (stash 3, mailbox 3); the unlimited case is the
// absence of a bound and is covered by the Rust tests, and capacity 0
// has no representation in the code (design M1), so it is not modeled.
//
// `overflowOrderKept` records whether every overflow so far has dropped
// only messages older than every survivor of that overflow.
//
// In traces that start with stashTerminated, id 0 is the original
// DeathWatch notice. Each resend represents sending that same notice
// and receiving it with an empty mailbox, outside fresh-id accounting.
module bounded_stash {
  pure val StashCap = 3
  pure val MailboxCap = 3
  pure val TerminatedId = 0

  type Termination = { introduced: bool, registered: bool, resends: int }
  type Action = Init | Tell | StashTerminated | StashNext | StashOverflow | StashTwice | UnstashAll | PreRestart
    | HandleOne | ResendTerminated | Stop
  type Buffer = { count: int, slots: List[int] }
  pure val EmptySlot = -1
  pure val EmptyBuffer: Buffer = { count: 0, slots: [EmptySlot, EmptySlot, EmptySlot, EmptySlot] }
  pure val SlotIndices = Set(0, 1, 2, 3)
  type DeadLetters = { count: int, entries: Set[(int, int)] }
  pure val EmptyDeadLetters: DeadLetters = { count: 0, entries: Set() }

  var stashed: Buffer
  var queued: Buffer
  var dead: DeadLetters
  var handled: List[int]
  var nextId: int
  var issuedIds: Set[int]
  var stopped: bool
  var overflowOrderKept: bool
  var termination: Termination
  var resentReceives: int
  var lastError: str
  var lastAction: Action

  action init = all {
    lastAction' = Init,
    lastError' = "none",
    stashed' = EmptyBuffer,
    queued' = EmptyBuffer,
    dead' = EmptyDeadLetters,
    handled' = [],
    nextId' = 0,
    issuedIds' = Set(),
    stopped' = false,
    overflowOrderKept' = true,
    termination' = { introduced: false, registered: false, resends: 0 },
    resentReceives' = 0,
  }

  // A normal delivery that lands in the bounded mailbox. The bound is
  // what lets the model build a queued backlog for `unstashAll`.
  action tell = all {
    lastAction' = Tell,
    lastError' = "none",
    not(stopped),
    queued.count < MailboxCap,
    queued' = appendBuffer(queued, nextId),
    nextId' = nextId + 1,
    issuedIds' = issuedIds.union(Set(nextId)),
    stashed' = stashed,
    dead' = dead,
    handled' = handled,
    stopped' = stopped,
    overflowOrderKept' = overflowOrderKept,
    termination' = termination,
    resentReceives' = resentReceives,
  }

  action stashTerminated = all {
    lastAction' = StashTerminated,
    lastError' = "none",
    not(stopped),
    nextId == 0,
    stashed' = appendBuffer(EmptyBuffer, TerminatedId),
    nextId' = nextId + 1,
    issuedIds' = issuedIds.union(Set(TerminatedId)),
    termination' = { ...termination, introduced: true },
    queued' = queued,
    dead' = dead,
    handled' = handled,
    stopped' = stopped,
    overflowOrderKept' = overflowOrderKept,
    resentReceives' = resentReceives,
  }

  action receiveHead(act: Action, copies: int, error: str): bool = {
    val id = queued.slots[0]
    all {
      lastAction' = act,
      lastError' = error,
      not(stopped),
      queued.count > 0,
      queued' = tailBuffer(queued),
      stashed' = if (copies == 0) stashed
        else if (copies == 1) appendBuffer(stashed, id)
        else appendBuffer(appendBuffer(stashed, id), id),
      handled' = if (copies == 0) handled.append(id) else handled,
      dead' = dead,
      nextId' = nextId,
      issuedIds' = issuedIds,
      stopped' = stopped,
      overflowOrderKept' = overflowOrderKept,
      termination' = consumeRegistration(id),
      resentReceives' = resentReceives,
    }
  }

  action stashNextWith(capacity: int): bool = all {
    stashed.count < capacity,
    receiveHead(StashNext, 1, "none"),
  }

  action stashNext = stashNextWith(StashCap)
  action stashNextBugOffByOne = stashNextWith(StashCap + 1)

  // ActorWithBoundedStashSpec: a full stash rejects the delivered message.
  action stashOverflowWith(error: str): bool = all {
    stashed.count == StashCap,
    receiveHead(StashOverflow, 0, error),
  }

  action stashOverflow = stashOverflowWith("stash_overflow")
  action stashOverflowBugNoError = stashOverflowWith("none")

  // ActorWithStashSpec: the second stash call in the same receive is rejected.
  action stashTwiceWith(copies: int, error: str): bool = all {
    stashed.count < StashCap,
    receiveHead(StashTwice, copies, error),
  }

  action stashTwice = stashTwiceWith(1, "double_stash")
  action stashTwiceBugAllowsDuplicate = stashTwiceWith(2, "none")

  // A fourth slot lets the off-by-one mutant exceed the modeled stash capacity.
  pure def makeBuffer(count: int, idAt: int => int): Buffer = {
    pure def slot(i: int): int = if (i < count) idAt(i) else EmptySlot
    { count: count, slots: [slot(0), slot(1), slot(2), slot(3)] }
  }

  pure def appendBuffer(buffer: Buffer, id: int): Buffer =
    { count: buffer.count + 1, slots: buffer.slots.replaceAt(buffer.count, id) }

  pure def tailBuffer(buffer: Buffer): Buffer = {
    count: buffer.count - 1,
    slots: [buffer.slots[1], buffer.slots[2], buffer.slots[3], EmptySlot],
  }

  pure def concatBuffers(front: Buffer, back: Buffer): Buffer =
    makeBuffer(front.count + back.count, i =>
      if (i < front.count) front.slots[i] else back.slots[i - front.count])

  pure def partitionStash(buffer: Buffer, room: int, drop: str): { victims: Buffer, keep: Buffer } = {
    val excess = if (buffer.count > room) buffer.count - room else 0
    val keep = buffer.count - excess
    if (drop == "newest")
      { victims: makeBuffer(excess, i => buffer.slots[keep + i]), keep: makeBuffer(keep, i => buffer.slots[i]) }
    else
      { victims: makeBuffer(excess, i => buffer.slots[i]), keep: makeBuffer(keep, i => buffer.slots[excess + i]) }
  }

  pure def activeSlots(buffer: Buffer): Set[int] = SlotIndices.filter(i => i < buffer.count)

  pure def victimsAreOlder(victims: Buffer, keep: Buffer): bool =
    activeSlots(victims).forall(v => activeSlots(keep).forall(k => victims.slots[v] < keep.slots[k]))

  // unstashAll with a choice of which side to drop: "oldest" is the
  // code, "newest" is the negative control. The newest `room` stashed
  // messages are prepended to the mailbox; the rest go to dead
  // letters, newest victim first.
  action unstashAllAs(act: Action, drop: str, registerOverflow: bool): bool = all {
    not(stopped),
    val room = MailboxCap - queued.count
    val partition = partitionStash(stashed, room, drop)
    val registeredIds = if (registerOverflow) stashed else partition.keep
    all {
      lastAction' = act,
      lastError' = "none",
      dead' = appendDeadLetters(dead, partition.victims, true),
      queued' = concatBuffers(partition.keep, queued),
      stashed' = EmptyBuffer,
      overflowOrderKept' = (overflowOrderKept and victimsAreOlder(partition.victims, partition.keep)),
      handled' = handled,
      nextId' = nextId,
      issuedIds' = issuedIds,
      stopped' = stopped,
      termination' = { ...termination, registered: termination.registered or containsTerminated(registeredIds) },
      resentReceives' = resentReceives,
    }
  }

  action unstashAllWith(drop: str, registerOverflow: bool): bool =
    unstashAllAs(UnstashAll, drop, registerOverflow)

  action unstashAll = unstashAllWith("oldest", true)
  action unstashAllBugNewest = unstashAllWith("newest", true)
  action unstashAllBugLosesTerminated = unstashAllWith("oldest", false)

  // The old incarnation returns its stash to the mailbox before replacement.
  action preRestart = unstashAllAs(PreRestart, "oldest", true)

  action preRestartBugSkipsUnstash = all {
    lastAction' = PreRestart,
    lastError' = "none",
    not(stopped),
    stashed' = EmptyBuffer,
    queued' = queued,
    dead' = dead,
    handled' = handled,
    nextId' = nextId,
    issuedIds' = issuedIds,
    stopped' = stopped,
    overflowOrderKept' = overflowOrderKept,
    termination' = termination,
    resentReceives' = resentReceives,
  }

  action handleOne = receiveHead(HandleOne, 0, "none")

  action resendTerminated = all {
    lastAction' = ResendTerminated,
    lastError' = "none",
    not(stopped),
    queued.count == 0,
    deadHasTerminated,
    termination.resends < 2,
    termination' = { ...termination, registered: false, resends: termination.resends + 1 },
    resentReceives' = if (termination.registered) resentReceives + 1 else resentReceives,
    stashed' = stashed,
    queued' = queued,
    dead' = dead,
    handled' = handled,
    nextId' = nextId,
    issuedIds' = issuedIds,
    stopped' = stopped,
    overflowOrderKept' = overflowOrderKept,
  }

  // The stop: postStop returns the stash to the bounded mailbox (the
  // same overflow choice as unstashAll), then the mailbox clean-up
  // hands everything left, in order, to dead letters.
  action stopWith(drop: str): bool = all {
    not(stopped),
    val room = if (MailboxCap > queued.count) MailboxCap - queued.count else 0
    val partition = partitionStash(stashed, room, drop)
    val victimsPublished = appendDeadLetters(dead, partition.victims, true)
    val stashPublished = appendDeadLetters(victimsPublished, partition.keep, false)
    all {
      lastAction' = Stop,
      lastError' = "none",
      dead' = appendDeadLetters(stashPublished, queued, false),
      queued' = EmptyBuffer,
      stashed' = EmptyBuffer,
      stopped' = true,
      overflowOrderKept' = (overflowOrderKept and victimsAreOlder(partition.victims, partition.keep)),
      handled' = handled,
      nextId' = nextId,
      issuedIds' = issuedIds,
      termination' = { ...termination, registered: false },
      resentReceives' = resentReceives,
    }
  }

  action stop = stopWith("oldest")

  // The defect that drops the stash on stop instead of returning it.
  action stopBugDropsStash = all {
    lastAction' = Stop,
    lastError' = "none",
    not(stopped),
    dead' = appendDeadLetters(dead, queued, false),
    queued' = EmptyBuffer,
    stashed' = EmptyBuffer,
    stopped' = true,
    overflowOrderKept' = overflowOrderKept,
    handled' = handled,
    nextId' = nextId,
    issuedIds' = issuedIds,
    termination' = { ...termination, registered: false },
    resentReceives' = resentReceives,
  }

  action replayStep = any {
    init, tell, stashTerminated, stashNext, stashOverflow, stashTwice, unstashAll, preRestart, handleOne,
    resendTerminated, stop,
  }

  // Start at the same init as the suffix after any reset. Empty unstashes and
  // restarts only clear the error and change the action tag, so they cannot
  // introduce an invariant violation.
  action step = any {
    all { stopped, init },
    tell,
    stashTerminated,
    stashNext,
    stashOverflow,
    stashTwice,
    all { stashed.count > 0, unstashAll },
    all { stashed.count > 0, preRestart },
    handleOne,
    resendTerminated,
    stop,
  }

  action stepBugOffByOne = any { step, stashNextBugOffByOne }
  action stepBugUnstashDropsNewest = any { step, unstashAllBugNewest }
  action stepBugUnstashLosesTerminated = any { step, unstashAllBugLosesTerminated }
  action stepBugStopDropsNewest = any { step, stopWith("newest") }
  action stepBugStopDropsStash = any { step, stopBugDropsStash }
  action stepBugStashOverflowNoError = any { step, stashOverflowBugNoError }
  action stepBugStashTwiceAllowsDuplicate = any { step, stashTwiceBugAllowsDuplicate }
  action stepBugPreRestartSkipsUnstash = any { step, preRestartBugSkipsUnstash }

  pure def bufferContains(buffer: Buffer, id: int): bool =
    activeSlots(buffer).exists(i => buffer.slots[i] == id)

  def containsTerminated(buffer: Buffer): bool =
    termination.introduced and bufferContains(buffer, TerminatedId)

  def consumeRegistration(id: int): Termination =
    if (id == TerminatedId) { ...termination, registered: false } else termination

  pure def appendDeadLetters(history: DeadLetters, buffer: Buffer, newestFirst: bool): DeadLetters = {
    count: history.count + buffer.count,
    entries: history.entries.union(activeSlots(buffer).map(i => {
      val source = if (newestFirst) buffer.count - 1 - i else i
      (history.count + i, buffer.slots[source])
    })),
  }

  val deadIds = dead.entries.map(entry => entry._2)
  val deadHasTerminated = termination.introduced and deadIds.contains(TerminatedId)
  val stashWithinCapacity = stashed.count <= StashCap
  val noLossNoDuplication =
    stashed.count + queued.count + dead.count + handled.length() == nextId
      and issuedIds.forall(id =>
        bufferContains(stashed, id) or bufferContains(queued, id) or
          deadIds.contains(id) or handled.indices().exists(i => handled[i] == id))
  val deadLettersAreOldestOnOverflow = overflowOrderKept
  val overflowedTerminatedCanBeReceived =
    (not(stopped) and deadHasTerminated) implies
      (if (termination.resends == 0) termination.registered else not(termination.registered) and resentReceives == 1)
  val overflowReportsError = (lastAction == StashOverflow) implies (lastError == "stash_overflow")
  val doubleStashReportsError = (lastAction == StashTwice) implies (lastError == "double_stash")
  val invariant =
    stashWithinCapacity
      and noLossNoDuplication
      and deadLettersAreOldestOnOverflow
      and overflowedTerminatedCanBeReceived
      and overflowReportsError
      and doubleStashReportsError

  run overflowDropsTheOldestTest =
    init
      .then(tell).then(tell).then(tell)
      .then(stashNext).then(stashNext).then(stashNext)
      .then(tell).then(tell)
      .then(unstashAll)
      .expect(dead == { count: 2, entries: Set((0, 1), (1, 0)) } and
        queued.slots.slice(0, queued.count) == [2, 3, 4] and stashed.count == 0)

  run stopReturnsTheStashInOrderTest =
    init
      .then(tell).then(tell)
      .then(stashNext).then(stashNext)
      .then(stop)
      .expect(dead == { count: 2, entries: Set((0, 0), (1, 1)) } and stopped)

  run bugNewestDroppedTest =
    init
      .then(tell).then(tell).then(tell)
      .then(stashNext).then(stashNext).then(stashNext)
      .then(tell).then(tell)
      .then(unstashAllBugNewest)
      .expect(not(deadLettersAreOldestOnOverflow) and not(invariant))

  run bugOffByOneCapacityTest =
    init
      .then(tell).then(tell).then(tell)
      .then(stashNext).then(stashNext).then(stashNext)
      .then(tell)
      .then(stashNextBugOffByOne)
      .expect(not(stashWithinCapacity))

  run bugStopDropsStashTest =
    init
      .then(tell).then(tell)
      .then(stashNext).then(stashNext)
      .then(stopBugDropsStash)
      .expect(not(noLossNoDuplication))

  run overflowedTerminatedIsReceivedOnceTest =
    init.then(stashTerminated)
      .then(tell).then(tell).then(tell)
      .then(unstashAll)
      .then(handleOne).then(handleOne).then(handleOne)
      .then(resendTerminated).then(resendTerminated)
      .expect(dead == { count: 1, entries: Set((0, TerminatedId)) } and resentReceives == 1 and invariant)

  run bugOverflowLosesTerminatedRegistrationTest =
    init.then(stashTerminated)
      .then(tell).then(tell).then(tell)
      .then(unstashAllBugLosesTerminated)
      .then(handleOne).then(handleOne).then(handleOne)
      .then(resendTerminated)
      .expect(dead == { count: 1, entries: Set((0, TerminatedId)) } and resentReceives == 0 and not(overflowedTerminatedCanBeReceived))

  run stashOverflowRejectsAtCapacityTest =
    init
      .then(tell).then(tell).then(tell)
      .then(stashNext).then(stashNext).then(stashNext)
      .then(tell)
      .then(stashOverflow)
      .expect(stashed.slots.slice(0, stashed.count) == [0, 1, 2]
        and handled == [3] and lastError == "stash_overflow" and invariant)

  run doubleStashRejectedTest =
    init.then(tell).then(stashTwice)
      .expect(stashed.slots.slice(0, stashed.count) == [0]
        and queued.count == 0 and lastError == "double_stash" and invariant)

  run preRestartUnstashesAllTest =
    init
      .then(tell).then(tell)
      .then(stashNext).then(stashNext)
      .then(tell).then(preRestart)
      .then(handleOne).then(handleOne).then(handleOne)
      .expect(stashed.count == 0 and queued.count == 0 and handled == [0, 1, 2] and not(stopped) and invariant)

  run bugStashOverflowNoErrorTest =
    init
      .then(tell).then(tell).then(tell)
      .then(stashNext).then(stashNext).then(stashNext)
      .then(tell)
      .then(stashOverflowBugNoError)
      .expect(not(overflowReportsError) and not(invariant))

  run bugDoubleStashAllowedTest =
    init.then(tell).then(stashTwiceBugAllowsDuplicate)
      .expect(stashed.slots.slice(0, stashed.count) == [0, 0]
        and not(noLossNoDuplication) and not(doubleStashReportsError) and not(invariant))

  run bugPreRestartSkipsUnstashTest =
    init
      .then(tell).then(tell)
      .then(stashNext).then(stashNext)
      .then(tell).then(preRestartBugSkipsUnstash)
      .expect(stashed.count == 0 and queued.count == 1 and not(noLossNoDuplication) and not(invariant))
}
