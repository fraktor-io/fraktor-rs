// spec-kind: interface
// The typed StashBuffer (#1200), from Pekko v2.0.0 only:
// `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala`.
//
// The buffer is a FIFO list of message ids with a fixed capacity. `stash`
// appends; when the buffer is full it throws `StashOverflowException` and
// the buffer stays as it was. `clear` empties it.
//
// `unstash(behavior, n)` fixes the number of messages it takes when it is
// called, `min(n, size)` (`.take(math.min(numberOfMessages, size))`), and
// `unstashAll` takes `size`. It then takes the head of the buffer one message
// at a time and lets the behavior handle it; before each take it checks again
// that the buffer is not empty (`hasNext = nonEmpty`). The behavior may stash
// or clear the same buffer while it handles a message. A message stashed then
// goes to the tail, so it is not taken in the same call unless the buffer was
// cleared before it; after a clear, the call stops taking unless something is
// stashed again.
//
// One action here is one whole call. Its `reactions` say what the behavior
// does while it handles the 1st, 2nd, ... taken message: nothing, stash one
// or two new messages into the same buffer, clear it, or clear it and then
// stash one. The behavior always stays alive here; a stopped behavior and the
// dead letters of the rest come with the system (T1).
//
// Classic's bounded stash (crates/fraktor-actor/specs/bounded_stash.qnt) is
// another mechanism: `unstashAll` prepends the stash to the mailbox, and an
// overflow drops the oldest messages to dead letters. The invariants they
// share are FIFO order and the capacity bound; the typed buffer instead
// handles the messages synchronously, bounds a call by the size at its start,
// and rejects a message that does not fit.
module stash_buffer {
  pure val Capacity = 3
  pure val MaxId = 6
  // A call takes at most the size of the buffer when it starts, so it never
  // stops at this bound.
  pure val MaxSteps = Capacity
  pure val Reactions = Set("none", "stash", "stashTwice", "clear", "clearThenStash")

  type Buffer = {
    buffer: List[int], cleared: Set[int], clearedCount: int, overflows: int, nextId: int, preservedOnOverflow: bool,
  }
  type Call = { store: Buffer, delivered: List[int], remaining: int, taken: int }

  var buffer: List[int]
  var delivered: List[int]
  var cleared: Set[int]
  // The size of `cleared`, kept as an integer so the conservation
  // invariant needs no set cardinality.
  var clearedCount: int
  var overflows: int
  var nextId: int
  var preservedOnOverflow: bool
  // The inputs of the last call, which the replay passes on: its `n`
  // (0 for `unstashAll`) and its reactions.
  var requested: int
  var reactions: List[str]
  // The size of the buffer when the last call started, how many messages it
  // took, and how many messages remain in an in-progress `step` call.
  var startSize: int
  var taken: int
  var remaining: int

  pure def min(a: int, b: int): int = if (a < b) a else b

  pure def add(store: Buffer): Buffer =
    if (store.buffer.length() < Capacity)
      { ...store, buffer: store.buffer.append(store.nextId), nextId: store.nextId + 1 }
    else {
      val rejected = { ...store, overflows: store.overflows + 1, nextId: store.nextId + 1 }
      // Check the whole queue at rejection and retain any failure after the queue drains.
      { ...rejected, preservedOnOverflow: (store.preservedOnOverflow and rejected.buffer == store.buffer) }
    }

  pure def empty(store: Buffer): Buffer =
    {
      ...store,
      buffer: [],
      cleared: store.cleared.union(store.buffer.foldl(Set(), (ids, id) => ids.union(Set(id)))),
      clearedCount: store.clearedCount + store.buffer.length(),
    }

  // A reaction is nothing, a stash or a clear, and then, for `stashTwice` and
  // `clearThenStash`, one more stash. Written as these two steps, not as one
  // branch per reaction, so Apalache encodes `add` twice instead of once per
  // branch (#1935).
  pure def react(store: Buffer, reaction: str): Buffer =
    val first =
      if (reaction == "stash" or reaction == "stashTwice") add(store)
      else if (reaction == "clear" or reaction == "clearThenStash") empty(store)
      else store
    if (reaction == "stashTwice" or reaction == "clearThenStash") add(first) else first

  // Takes the head while the call may still take one and the buffer is not
  // empty, and lets the behavior react to it. A call that stops taking never
  // takes again, so the `i`-th round takes the `i`-th message and reads the
  // reaction at the fixed index `i` (#1935).
  pure def takeStep(call: Call, reaction: str): Call =
    if (call.remaining > 0 and call.store.buffer.length() > 0) {
      val first = call.store.buffer.head()
      {
        store: react({ ...call.store, buffer: call.store.buffer.tail() }, reaction),
        delivered: call.delivered.append(first),
        remaining: call.remaining - 1,
        taken: call.taken + 1,
      }
    } else call

  pure def takeOne(call: Call, plan: List[str], i: int): Call =
    takeStep(call, if (i < plan.length()) plan[i] else "none")

  action keepCall = all {
    requested' = requested, reactions' = reactions, startSize' = startSize, taken' = taken, remaining' = remaining,
  }

  action keep(store: Buffer): bool = all {
    buffer' = store.buffer,
    cleared' = store.cleared,
    clearedCount' = store.clearedCount,
    overflows' = store.overflows,
    nextId' = store.nextId,
    preservedOnOverflow' = store.preservedOnOverflow,
  }

  val current: Buffer = {
    buffer: buffer, cleared: cleared, clearedCount: clearedCount, overflows: overflows, nextId: nextId,
    preservedOnOverflow: preservedOnOverflow,
  }

  action init = all {
    buffer' = [],
    delivered' = [],
    cleared' = Set(),
    clearedCount' = 0,
    overflows' = 0,
    nextId' = 1,
    preservedOnOverflow' = true,
    requested' = 0,
    reactions' = [],
    startSize' = 0,
    taken' = 0,
    remaining' = 0,
  }

  action stash = all { remaining == 0, nextId <= MaxId, keep(add(current)), delivered' = delivered, keepCall }
  action clear = all { remaining == 0, buffer.length() > 0, keep(empty(current)), delivered' = delivered, keepCall }

  // `unstash(behavior, n, wrap)`, or `unstashAll` for `n == 0`. An empty
  // buffer returns the behavior without a call.
  action call(n: int, plan: List[str]): bool = all {
    remaining == 0,
    buffer.length() > 0,
    val count = if (n == 0) buffer.length() else min(n, buffer.length())
    val start = { store: current, delivered: delivered, remaining: count, taken: 0 }
    val done = range(0, MaxSteps).foldl(start, (c, i) => takeOne(c, plan, i))
    all {
      keep(done.store),
      delivered' = done.delivered,
      requested' = n,
      reactions' = plan,
      startSize' = buffer.length(),
      taken' = done.taken,
      remaining' = 0,
    },
  }

  // Starts an unstash call of `count` messages (1..buffer.length()) and takes
  // the first message with one reaction. Remaining messages are taken one per
  // step by `stepUnstash`, avoiding a 3-deep nested `react` in one step (#2296).
  action startUnstash = all {
    remaining == 0,
    nextId <= MaxId,
    buffer.length() > 0,
    nondet n = Set(1, 2, 3).oneOf()
    nondet r0 = Reactions.oneOf()
    val count = min(n, buffer.length())
    val callStart = { store: current, delivered: delivered, remaining: count, taken: 0 }
    val done = takeStep(callStart, r0)
    all {
      n <= buffer.length(),
      keep(done.store),
      delivered' = done.delivered,
      requested' = 0,
      reactions' = [],
      startSize' = buffer.length(),
      taken' = done.taken,
      remaining' = if (done.store.buffer.length() == 0) 0 else done.remaining,
    },
  }

  action stepUnstash = all {
    remaining > 0,
    buffer.length() > 0,
    nondet r = Reactions.oneOf()
    val start = { store: current, delivered: delivered, remaining: remaining, taken: taken }
    val done = takeStep(start, r)
    all {
      keep(done.store),
      delivered' = done.delivered,
      requested' = requested,
      reactions' = reactions,
      startSize' = startSize,
      taken' = done.taken,
      remaining' = if (done.store.buffer.length() == 0) 0 else done.remaining,
    },
  }

  action step = any { stash, clear, startUnstash, stepUnstash }

  // Broken buffers the invariant must reject (#1805). They are not steps.
  // A full buffer that drops the message without the
  // `StashOverflowException` (StashBufferImpl.scala:74-77).
  action stashBugDropsOverflow = all {
    buffer.length() == Capacity,
    keep({ ...current, nextId: nextId + 1 }),
    delivered' = delivered,
    keepCall,
  }

  // A call that takes the head but hands the next message to the behavior,
  // so one message is lost and another is both delivered and buffered.
  action callBugDeliversNext = all {
    buffer.length() > 1,
    keep({ ...current, buffer: buffer.tail() }),
    delivered' = delivered.append(buffer[1]),
    keepCall,
  }

  // A call that takes the head without handing it to the behavior
  // (StashBufferImpl.scala:178-180, 202-208).
  action callBugLosesTaken = all {
    buffer.length() > 0,
    keep({ ...current, buffer: buffer.tail() }),
    delivered' = delivered,
    keepCall,
  }

  pure def increasing(ids: List[int]): bool =
    ids.indices().forall(i => i == 0 or ids[i - 1] < ids[i])

  val withinCapacity = buffer.length() <= Capacity
  val overflowPreservesContents = preservedOnOverflow
  val firstInFirstOut = increasing(delivered) and increasing(buffer)
  val callTakesAtMostItsStartSize = taken <= startSize
  val clearedNeverDelivered = delivered.foldl(true, (ok, id) => ok and not(cleared.contains(id)))
  // Every id handed out (1 .. nextId - 1) is counted once: in the buffer,
  // delivered, cleared, or rejected as an overflow.
  val messagesConserved = buffer.length() + delivered.length() + clearedCount + overflows == nextId - 1
  // Ids are handed out in increasing order and a call takes the head, so
  // every delivered id is below every buffered one. With `firstInFirstOut`
  // no id is both delivered and buffered, and the count above cannot balance
  // a lost id with a duplicate.
  val deliveredBeforeBuffered =
    delivered.length() == 0 or buffer.length() == 0 or delivered[delivered.length() - 1] < buffer.head()
  val invariant = withinCapacity and firstInFirstOut and callTakesAtMostItsStartSize and clearedNeverDelivered
    and messagesConserved and deliveredBeforeBuffered and overflowPreservesContents

  // StashBufferSpec "be able to stash while unstashing": the message the
  // behavior stashes again goes to the tail and stays for the next call.
  run stashWhileUnstashingTest =
    init
      .then(stash).then(stash)
      .then(call(0, ["none", "stash"]))
      .expect(delivered == [1, 2] and buffer == [3])

  // StashBufferSpec "unstash at most the number of messages in the buffer".
  run unstashAtMostTest =
    init
      .then(stash).then(stash).then(stash)
      .then(call(4, ["none", "stashTwice", "none"]))
      .then(call(4, []))
      .expect(delivered == [1, 2, 3, 4, 5] and buffer == [])

  // StashBufferSpec "be able to clear while unstashing": the message after
  // the clear is not handled.
  run clearWhileUnstashingTest =
    init
      .then(stash).then(stash).then(stash)
      .then(call(0, ["none", "clear", "none"]))
      .expect(delivered == [1, 2] and buffer == [] and cleared == Set(3))

  // A message stashed after a clear in the same call is taken while the call
  // may still take one: the call checks the live buffer.
  run stashAfterClearInCallTest =
    init
      .then(stash).then(stash)
      .then(call(0, ["clearThenStash"]))
      .expect(delivered == [1, 3] and buffer == [] and cleared == Set(2))

  // StashBufferSpec "enforce capacity" and StashBufferImpl.scala:73-89.
  run enforceCapacityTest =
    init
      .then(stash).then(stash).then(stash)
      .then(stash)
      .then(call(0, []))
      .expect(buffer == [] and delivered == [1, 2, 3] and overflows == 1 and overflowPreservesContents)

  // StashBufferSpec "process elements in the right order" and
  // "unstash to returned behaviors": a partial call delivers the head
  // and leaves the tail for the next call.
  run processInOrderTest =
    init
      .then(stash).then(stash).then(stash)
      .then(call(1, []))
      .then(call(0, []))
      .expect(buffer == [] and delivered == [1, 2, 3])

  // A call for fewer messages than the buffer holds leaves the rest, and
  // a clear drops it.
  run unstashSomeTest =
    init
      .then(stash).then(stash).then(stash)
      .then(call(1, []))
      .then(clear)
      .expect(delivered == [1] and buffer == [] and cleared == Set(2, 3))

  // #1805: a full buffer that drops the message without an overflow loses it.
  run bugOverflowNotRecordedTest =
    init
      .then(stash).then(stash).then(stash)
      .then(stashBugDropsOverflow)
      .expect(buffer == [1, 2, 3] and overflows == 0 and not(messagesConserved) and not(invariant))

  // #1805: a call that takes a message without delivering it loses it.
  run bugUnstashLosesTakenTest =
    init
      .then(stash).then(stash)
      .then(callBugLosesTaken)
      .expect(buffer == [2] and delivered == [] and not(messagesConserved) and not(invariant))

  // #1805: a call that delivers the next message instead of the head loses
  // the head and duplicates the next one; the count still balances.
  run bugUnstashDeliversNextTest =
    init
      .then(stash).then(stash)
      .then(callBugDeliversNext)
      .expect(buffer == [2] and delivered == [2] and messagesConserved and not(deliveredBeforeBuffered) and not(invariant))
}
