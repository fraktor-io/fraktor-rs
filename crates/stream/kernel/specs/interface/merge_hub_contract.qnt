// spec-kind: interface

// What users can rely on from a MergeHub: many producers, one consumer.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
// - Hub.scala is stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala.
// - HubSpec.scala is stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HubSpec.scala.
// - stream-dynamic.md is docs/src/main/paradox/stream/stream-dynamic.md.
//
// What another model imports: the module `merge_hub_rules`, and `stream_hub_types` for the types that
// the hubs share.
//
//   import stream_hub_types.* from "./partition_hub_contract"
//   import merge_hub_rules.* from "./merge_hub_contract"
//
// 1. Carry one more variable, `var s: Contract`, which starts as `start(..)` with the two settings.
// 2. Tell it what happens, with the functions under "What users do" and "What the hub does". A step in
//    which nothing of this happens keeps `s`. Pass the elements that your own queue takes and gives
//    out, never those that `s` expects. When its consumer leaves, tell `leave`. When your hub handles
//    that, tell `close`, before it cancels anybody. When your hub ends by itself, tell `endWith` as
//    soon as its consumer sees that, and `close` before it if a producer sees it earlier.
// 3. Check `contractHolds(s, quiet)`. `quiet` says that your system has no step left, whatever users
//    have still to do. Write it from the conditions of your own steps.
//
// `merge_hub_contract` below uses the rules in this way.
//
// The hub is an actor in all but name. It handles one signal after the other (sequential processing),
// and every rule is about that order. To join, to leave, and to call the drain are messages: nobody
// waits for the hub (fire and forget). A producer that fails is removed and the others go on (let it
// crash). How elements travel from the producers to the hub is not visible, and so not stated here.
//
// The promises. "Code" marks what Pekko's code does and no document says.
//
// - `firstComeFirstServed`. What producers hand over reaches the consumer once, in the order in which
//   the hub took it: stream-dynamic.md:100-101 and 112-114, Hub.scala:228-234 and 265-281. So the
//   elements of one producer keep their order. A producer that completes or fails leaves behind what
//   it has handed over: Hub.scala:72, 401-404 and 417-423, HubSpec.scala:321-330.
// - `consumerSetsThePace`. An element comes only when the consumer has asked for it, and what waits
//   comes as soon as it asks: Hub.scala:263-299, HubSpec.scala:112-150.
// - `producerBufferKept`. A producer is asked for `perProducerBufferSize` elements before the consumer
//   takes any: Hub.scala:75. It is asked again in portions of half that size, rounded up, each time
//   as many of its elements have been delivered: Hub.scala:200-225, 379-382 and 406-431,
//   HubSpec.scala:102-153.
// - `newcomersAreDecided`. A producer may join at any time: stream-dynamic.md:112-114. The hub refuses
//   it, by cancelling it, once the drain has begun (Hub.scala:57-61), once the hub has ended
//   (Hub.scala:72-73, HubSpec.scala:56-63 and 86-100), and while `maxTotalBufferSize` elements or more
//   wait (Hub.scala:92-95 and 303, HubSpec.scala:155-214). It never cancels a producer that it has
//   taken on, unless it has ended: Hub.scala:94, HubSpec.scala:216-250.
// - `onlyADrainEnds`. The stream of the consumer completes only through `drainAndComplete`, and it
//   never fails: Hub.scala:57-61 and 72, HubSpec.scala:308-330. It completes after every connected
//   producer has ended and the consumer has got everything: Hub.scala:245-261, HubSpec.scala:332-367.
// - `drainEnds`. Then it does complete: Hub.scala:60, HubSpec.scala:361-362 and 410-418.
// - `everyProducerIsReleased`. When the hub has ended, every producer is cancelled, also one that
//   joins later: Hub.scala:72-73, 346-364 and 384-400, HubSpec.scala:56-100. A consumer that fails and
//   a materializer that stops the hub have the same effect (code).
//
// Where Pekko's document and its code disagree. fraktor follows the code. This was run on the
// published pekko-stream 2.0.0.
//
// - The document says that the hub completes "as soon as all the currently connected producers
//   complete": Hub.scala:59, 112-113. The code notices that a producer has left only while the consumer
//   waits for an element, because the hub reads its queue only then: Hub.scala:228-233, 265-299. So the
//   completion waits for one more request of the consumer. The one exception is a hub to which no
//   producer ever connected. It completes at once: Hub.scala:248-251, HubSpec.scala:410-418.
//
// Where Pekko promises less than one might expect:
//
// - The drain begins some time after the call: Hub.scala:245-253, HubSpec.scala:351 and 388. A producer
//   that joins meanwhile is taken on or refused. `beginDrain` is the moment itself. Users do not see
//   it, but it lies between the call and the first producer that is refused for it.
// - The hub ends some time after its consumer has left: Hub.scala:346-348 and 386-397. A producer that
//   joins meanwhile is asked, and cancelled when the hub ends (run on the published pekko-stream
//   2.0.0). `close` is the moment itself.
// - The hub looks at the drain, at its own end and at the buffer when a producer joins, not when it is
//   told about the producer: Hub.scala:384-400. So what held at any moment since the producer joined
//   can decide. A producer that is taken on in the moment in which a drain finds nothing more to wait
//   for is cancelled again, and what it has handed over is lost. `late` holds such producers, until one
//   of their elements arrives. The hub looks for that moment only while the consumer waits, or before
//   any producer has connected: Hub.scala:228-261. At any other time it finds the producer in its queue
//   and serves it (run on the published pekko-stream 2.0.0).
// - `maxTotalBufferSize` limits newcomers only. The elements that wait can be more than that:
//   Hub.scala:94-95 and 385.
//
// Changed on purpose: nothing a user can observe. The model leaves out
//
// - that each materialization of the Source is a hub of its own (Hub.scala:69-70): this is one hub;
// - the checks of the two settings (Hub.scala:194-195);
// - the line in the log when a producer fails (Hub.scala:417-423).
//
// How far the checks go. Apalache covers every walk of three steps from `init`, which may start with
// producers in place, and only two steps in the quick run of CI. `quint run` samples walks of 20 steps.
// The runs at the end play the longer scenarios and the broken versions.

// The contract as pure functions. This is the module to import.
module merge_hub_rules {
  import stream_hub_types.* from "./partition_hub_contract"

  // The `nth` element of the producer `from`.
  type Element = { from: str, nth: int }

  // What can be seen from outside.
  type Observation = {
    // Producers that are asked for their next element, and those that the hub has cancelled.
    asking: Set[str],
    cancelled: Set[str],
    // What the consumer has got, in that order, and how its stream has ended.
    received: List[Element],
    end: End,
  }

  type Contract = {
    observed: Observation,
    // `perProducerBufferSize` and `maxTotalBufferSize`. Zero is no limit.
    perProducer: int,
    total: int,
    // What users have done. `wanted` counts the elements that the consumer has asked for.
    joined: Set[str],
    given: List[Element],
    finished: Set[str],
    wanted: int,
    consumerGone: bool,
    drainCalled: bool,
    // What the rules remember. The drain has begun; the hub has ended; the producers that the hub has
    // taken on; those of them that a drain need not wait for.
    draining: bool,
    closed: bool,
    takenOn: Set[str],
    late: Set[str],
    // Producers that joined after the drain had begun or the hub had ended, and those that since they
    // joined have met a moment with room in the total buffer or with a reason to refuse them.
    tooLate: Set[str],
    foundRoom: Set[str],
    foundReason: Set[str],
    // How many more elements each producer may be asked for, and how many of its elements have been
    // delivered since its last portion.
    room: str -> int,
    delivered: str -> int,
  }

  pure def start(perProducer: int, total: int): Contract = {
    observed: { asking: Set(), cancelled: Set(), received: List(), end: Open },
    perProducer: perProducer, total: total,
    joined: Set(), given: List(), finished: Set(), wanted: 0, consumerGone: false, drainCalled: false,
    draining: false, closed: false, takenOn: Set(), late: Set(),
    tooLate: Set(), foundRoom: Set(), foundReason: Set(),
    room: Map(), delivered: Map(),
  }

  pure def isOver(c: Contract): bool = c.closed or c.observed.end != Open
  pure def waitingFor(c: Contract): int = c.given.length() - c.observed.received.length()
  pure def isFull(c: Contract): bool = c.total > 0 and waitingFor(c) >= c.total
  pure def consumerWaits(c: Contract): bool = c.wanted > c.observed.received.length()
  pure def portion(c: Contract): int = (c.perProducer + 1) / 2

  // Producers that the hub has neither taken on nor refused, and those that are connected to it.
  pure def undecided(c: Contract): Set[str] =
    c.joined.filter(p => not(p.in(c.takenOn)) and not(p.in(c.observed.cancelled)))
  pure def connected(c: Contract): Set[str] =
    c.takenOn.filter(p => not(p.in(c.finished)) and not(p.in(c.observed.cancelled)))

  // Every newcomer meets the state that an event leaves behind.
  pure def meet(c: Contract): Contract = {
    val undecidedNow = undecided(c)
    val room = not(isFull(c))
    val reason = isFull(c) or c.draining or isOver(c)
    {
      ...c,
      foundRoom: c.joined.filter(p => p.in(c.foundRoom) or (room and p.in(undecidedNow))),
      foundReason: c.joined.filter(p => p.in(c.foundReason) or (reason and p.in(undecidedNow))),
    }
  }

  // A drain has nothing more to wait for.
  pure def isDrained(c: Contract): bool = and {
    c.draining,
    c.takenOn.exclude(c.late).subseteq(c.finished),
    c.given.indices().forall(i => i < c.observed.received.length() or c.given[i].from.in(c.late)),
  }
  // The hub notices that only while the consumer waits, or if no producer ever connected.
  pure def mayComplete(c: Contract): bool =
    isDrained(c) and (consumerWaits(c) or c.takenOn.subseteq(c.late))

  // What users do. A producer joins before it looks at the state of the hub, and hands over an element
  // only when it is asked. Its end, by completion or by failure, reaches the hub after the hub has
  // decided about it (Hub.scala:384-400).
  pure def join(c: Contract, producer: str): Contract = meet({
    ...c,
    joined: c.joined.union(Set(producer)),
    tooLate: if (c.draining or isOver(c)) c.tooLate.union(Set(producer)) else c.tooLate,
    room: c.room.put(producer, c.perProducer),
    delivered: c.delivered.put(producer, 0),
  })

  pure def nextOf(c: Contract, producer: str): Element =
    { from: producer, nth: c.given.select(e => e.from == producer).length() }

  pure def give(c: Contract, element: Element): Contract = meet({
    ...c,
    given: c.given.append(element),
    room: c.room.setBy(element.from, n => n - 1),
    observed: { ...c.observed, asking: c.observed.asking.exclude(Set(element.from)) },
  })

  pure def finish(c: Contract, producer: str): Contract = {
    ...c,
    finished: c.finished.union(Set(producer)),
    observed: { ...c.observed, asking: c.observed.asking.exclude(Set(producer)) },
  }

  pure def askFor(c: Contract, more: int): Contract = { ...c, wanted: c.wanted + more }
  // The consumer cancels or fails, or somebody stops the stream of the hub. The hub does not know yet.
  pure def leave(c: Contract): Contract =
    { ...c, consumerGone: true, wanted: c.observed.received.length() }
  pure def callDrain(c: Contract): Contract = { ...c, drainCalled: true }

  // What the hub does. It takes a producer on by asking it for the first time.
  pure def ask(c: Contract, producer: str): Contract = {
    ...c,
    takenOn: c.takenOn.union(Set(producer)),
    late:
      if (mayComplete(c) and not(producer.in(c.takenOn))) c.late.union(Set(producer)) else c.late,
    observed: { ...c.observed, asking: c.observed.asking.union(Set(producer)) },
  }

  pure def cancel(c: Contract, producer: str): Contract = {
    ...c, observed: {
      ...c.observed,
      asking: c.observed.asking.exclude(Set(producer)),
      cancelled: c.observed.cancelled.union(Set(producer)),
    },
  }

  pure def deliver(c: Contract, element: Element): Contract = {
    val count = c.delivered.get(element.from) + 1
    val due = count == portion(c)
    meet({
      ...c,
      // An element shows that the hub knows its producer, and so a drain waits for it.
      late: c.late.exclude(Set(element.from)),
      delivered: c.delivered.put(element.from, if (due) 0 else count),
      room: if (due) c.room.setBy(element.from, n => n + portion(c)) else c.room,
      observed: { ...c.observed, received: c.observed.received.append(element) },
    })
  }

  pure def beginDrain(c: Contract): Contract = meet({ ...c, draining: true })
  pure def close(c: Contract): Contract = meet({ ...c, closed: true })
  // The consumer sees the end of the hub.
  pure def endWith(c: Contract, end: End): Contract =
    meet({ ...c, observed: { ...c.observed, end: end } })

  // The promises.
  pure def firstComeFirstServed(c: Contract): bool = {
    val received = c.observed.received
    received.length() <= c.given.length() and received.indices().forall(i => received[i] == c.given[i])
  }

  pure def consumerSetsThePace(c: Contract, quiet: bool): bool = and {
    c.observed.received.length() <= c.wanted,
    (quiet and not(isOver(c)) and consumerWaits(c)) implies waitingFor(c) == 0,
  }

  pure def producerBufferKept(c: Contract, quiet: bool): bool = and {
    c.observed.asking.forall(p => c.room.get(p) > 0),
    (quiet and not(isOver(c))) implies
      connected(c).forall(p => c.room.get(p) > 0 implies p.in(c.observed.asking)),
  }

  pure def newcomersAreDecided(c: Contract, quiet: bool): bool = and {
    c.takenOn.forall(p => p.in(c.foundRoom) and not(p.in(c.tooLate))),
    c.observed.cancelled.forall(p => if (p.in(c.takenOn)) isOver(c) else p.in(c.foundReason)),
    quiet implies undecided(c) == Set(),
  }

  pure def onlyADrainEnds(c: Contract): bool = match c.observed.end {
    | Open => c.closed implies (c.consumerGone or mayComplete(c))
    | Completed => mayComplete(c)
    | Failed => false
    // Who stops the stream of this hub stops its consumer: `leave`, and no end that the consumer sees.
    | Stopped => false
  }

  pure def drainEnds(c: Contract, quiet: bool): bool = quiet implies and {
    c.closed implies (c.consumerGone or c.observed.end != Open),
    not(isOver(c)) implies and {
      c.drainCalled implies c.draining,
      not(and {
        c.draining, connected(c) == Set(), waitingFor(c) == 0, consumerWaits(c) or c.takenOn == Set(),
      }),
    },
  }

  pure def everyProducerIsReleased(c: Contract, quiet: bool): bool =
    (quiet and (isOver(c) or c.consumerGone)) implies
      c.joined.forall(p => p.in(c.finished) or p.in(c.observed.cancelled))

  pure def contractHolds(c: Contract, quiet: bool): bool = and {
    firstComeFirstServed(c),
    consumerSetsThePace(c, quiet),
    producerBufferKept(c, quiet),
    newcomersAreDecided(c, quiet),
    onlyADrainEnds(c),
    drainEnds(c, quiet),
    everyProducerIsReleased(c, quiet),
  }
}

// The simplest system that keeps the contract: one list of elements that wait.
module merge_hub_contract {
  import stream_hub_types.* from "./partition_hub_contract"
  import merge_hub_rules.*

  pure val Producers = Set("a", "b", "c")
  pure val MaxElements = 5

  var s: Contract
  var waiting: List[Element]
  // Producers of which this system has lost track, "drain" for the call, or "consumer" for its leaving.
  // Only a broken version loses one.
  var lost: Set[str]

  // Some producers are connected from the start, so that a few steps lead to every kind of end.
  action init = {
    nondet perProducer = Set(1, 2, 3).oneOf()
    nondet total = Set(0, 1, 2).oneOf()
    nondet here = Set(Set(), Set("a"), Set("a", "b")).oneOf()
    nondet more = Set(0, 1, 2).oneOf()
    all {
      s' = askFor(here.fold(start(perProducer, total), (c, p) => ask(join(c, p), p)), more),
      waiting' = List(),
      lost' = Set(),
    }
  }

  val unwelcome = s.draining or isOver(s) or isFull(s)
  val newcomers = undecided(s).filter(p => not(p.in(lost)))
  val canAsk =
    if (isOver(s)) Set()
    else connected(s).exclude(s.observed.asking).exclude(lost).filter(p => s.room.get(p) > 0)
  val canDeliver = not(isOver(s)) and consumerWaits(s) and waiting.length() > 0
  val canBeginDrain = and {
    s.drainCalled, not(s.draining), not(isOver(s)), not("drain".in(lost)),
  }
  val isDrainedNow = and {
    s.draining, waiting.length() == 0, connected(s) == Set() and s.takenOn.intersect(lost) == Set(),
    consumerWaits(s) or s.takenOn == Set(),
  }
  val canComplete = and {
    s.observed.end == Open, not(s.consumerGone), not("consumer".in(lost)), s.closed or isDrainedNow,
  }
  val canClose = s.consumerGone and not(isOver(s)) and not("consumer".in(lost))
  val canCancel =
    if (isOver(s)) s.joined.exclude(s.finished).exclude(s.observed.cancelled).exclude(lost) else Set()
  val quiet = and {
    newcomers == Set(), canAsk == Set(), canCancel == Set(),
    not(canDeliver), not(canBeginDrain), not(canComplete), not(canClose),
  }

  action change(after: Contract, left: List[Element]): bool =
    all { s' = after, waiting' = left, lost' = lost }
  action changeAndLose(after: Contract, producer: str): bool =
    all { s' = after, waiting' = waiting, lost' = lost.union(Set(producer)) }

  // What the hub does by itself.
  action takeOn(p: str): bool =
    all { p.in(newcomers), not(unwelcome), change(ask(s, p), waiting) }
  action hubTakesOn = { nondet p = newcomers.oneOf() takeOn(p) }
  action refuse(p: str): bool = all { p.in(newcomers), unwelcome, change(cancel(s, p), waiting) }
  action hubRefuses = { nondet p = newcomers.oneOf() refuse(p) }
  action askAgain(p: str): bool = all { p.in(canAsk), change(ask(s, p), waiting) }
  action hubAsks = { nondet p = canAsk.oneOf() askAgain(p) }
  action hubDelivers = all { canDeliver, change(deliver(s, waiting.head()), waiting.tail()) }
  action drainBegins = all { canBeginDrain, change(beginDrain(s), waiting) }
  action hubCompletes = all { canComplete, change(endWith(s, Completed), waiting) }
  action hubCloses = all { canClose, change(close(s), List()) }
  action release(p: str): bool = all { p.in(canCancel), change(cancel(s, p), waiting) }
  action hubCancels = { nondet p = canCancel.oneOf() release(p) }

  // What users do.
  action joinOf(p: str): bool = all { not(p.in(s.joined)), change(join(s, p), waiting) }
  action producerJoins = { nondet p = Producers.oneOf() joinOf(p) }

  action giveOf(p: str): bool =
    all { p.in(s.observed.asking), change(give(s, nextOf(s, p)), waiting.append(nextOf(s, p))) }
  action producerGives =
    all { s.given.length() < MaxElements, nondet p = s.observed.asking.oneOf() giveOf(p) }

  action finishOf(p: str): bool = all { p.in(connected(s)), change(finish(s, p), waiting) }
  action producerCompletes = { nondet p = connected(s).oneOf() finishOf(p) }
  action producerFails = { nondet p = connected(s).oneOf() finishOf(p) }

  val consumerIsThere = not(isOver(s)) and not(s.consumerGone)
  action askOf(more: int): bool = all { consumerIsThere, change(askFor(s, more), waiting) }
  action consumerAsks =
    all { s.wanted <= MaxElements, nondet more = Set(1, 2).oneOf() askOf(more) }
  action consumerCancels = all { consumerIsThere, change(leave(s), waiting) }
  action consumerFails = all { consumerIsThere, change(leave(s), waiting) }
  action hubIsStopped = all { consumerIsThere, change(leave(s), waiting) }

  action drainIsCalled = all { not(s.drainCalled), change(callDrain(s), waiting) }

  // The choices are nested, so that few of the random walks end soon.
  action step = any {
    hubTakesOn, hubRefuses, hubAsks, hubDelivers, drainBegins, hubCompletes, hubCloses, hubCancels,
    producerJoins, producerGives, any { producerCompletes, producerFails }, consumerAsks,
    any { drainIsCalled, any { consumerCancels, consumerFails, hubIsStopped } },
  }

  // Nobody acts. A replay looks here whether the hub has really no step left, also at the end of a walk.
  action nobodyActs = all { quiet, change(s, waiting) }

  // The part of `step` with one possible outcome: users act only when the hub has no step left. It
  // never ends, because nobody has to act.
  action settledStep = any {
    hubTakesOn, hubRefuses, hubAsks, hubDelivers, drainBegins, hubCompletes, hubCloses, hubCancels,
    all {
      quiet,
      any {
        producerJoins, producerGives, any { producerCompletes, producerFails }, consumerAsks,
        any { drainIsCalled, any { consumerCancels, consumerFails, hubIsStopped, nobodyActs } },
      },
    },
  }

  val invariant = contractHolds(s, quiet)

  // Broken versions. None is part of `step`; each run below names what catches it.
  action deliverBugNewestFirst = all {
    canDeliver, waiting.length() > 1,
    val last = waiting.length() - 1
    change(deliver(s, waiting[last]), waiting.slice(0, last)),
  }

  action deliverBugTwice = all { canDeliver, change(deliver(s, waiting.head()), waiting) }

  action deliverBugUnasked = all {
    not(isOver(s)), not(consumerWaits(s)), waiting.length() > 0,
    change(deliver(s, waiting.head()), waiting.tail()),
  }

  action askBugWithoutRoom = {
    nondet p = connected(s).filter(x => s.room.get(x) == 0).oneOf()
    change(ask(s, p), waiting)
  }

  // From now on the hub never asks this producer again.
  action askBugForgetsProducer = {
    nondet p = connected(s).exclude(s.observed.asking).exclude(lost).oneOf()
    changeAndLose(s, p)
  }

  action failBugDropsWhatWaits = {
    nondet p = connected(s).oneOf()
    change(finish(s, p), waiting.select(e => e.from != p))
  }

  // The hub goes on as if the producer were still there.
  action failBugIsNotNoticed = {
    nondet p = connected(s).oneOf()
    changeAndLose(finish(s, p), p)
  }

  action failBugReachesConsumer = {
    nondet p = connected(s).oneOf()
    change(endWith(finish(s, p), Failed), List())
  }

  action joinBugRefusedWithoutReason = {
    nondet p = newcomers.oneOf()
    all { not(unwelcome), change(cancel(s, p), waiting) }
  }

  action joinBugTakenOnTooLate = {
    nondet p = newcomers.oneOf()
    all { s.draining or isOver(s), change(ask(s, p), waiting) }
  }

  action joinBugIgnoresTotal = {
    nondet p = newcomers.oneOf()
    all { isFull(s), not(s.draining), not(isOver(s)), change(ask(s, p), waiting) }
  }

  // The hub never answers this newcomer.
  action joinBugIsNotNoticed = {
    nondet p = newcomers.oneOf()
    changeAndLose(s, p)
  }

  action totalBugCancelsConnected = {
    nondet p = connected(s).oneOf()
    all { isFull(s), not(isOver(s)), change(cancel(s, p), waiting) }
  }

  action completeBugWithoutDrain = all {
    not(s.drainCalled), not(isOver(s)), s.takenOn != Set(), connected(s) == Set(), consumerWaits(s),
    waiting.length() == 0, change(endWith(s, Completed), waiting),
  }

  action drainBugIsNotNoticed = all { canBeginDrain, changeAndLose(s, "drain") }

  action drainBugIgnoresConnected = all {
    s.draining, not(isOver(s)), connected(s) != Set(), waiting.length() == 0, consumerWaits(s),
    change(endWith(s, Completed), waiting),
  }

  action drainBugDropsWhatWaits = all {
    s.draining, not(isOver(s)), connected(s) == Set(), waiting.length() > 0,
    change(endWith(s, Completed), List()),
  }

  // What the document says: the hub completes as soon as its last producer has.
  action drainBugCompletesUnasked = all {
    s.draining, not(isOver(s)), s.takenOn != Set(), connected(s) == Set(), waiting.length() == 0,
    not(consumerWaits(s)), change(endWith(s, Completed), waiting),
  }

  // The hub has taken a producer on in time and ends as if it had not.
  action drainBugOverlooksNewcomer = all {
    s.draining, not(isOver(s)), connected(s) != Set(), waiting.length() > 0, consumerWaits(s),
    change(endWith(s, Completed), List()),
  }

  // The hub has ended, and its consumer never hears of it.
  action completeBugIsNotTold = all { canComplete, changeAndLose(close(s), "consumer") }

  action closeBugWithoutReason = all { consumerIsThere, change(close(s), List()) }
  action closeBugIsNotNoticed = all { canClose, changeAndLose(s, "consumer") }

  action endBugForgetsProducer = { nondet p = canCancel.oneOf() changeAndLose(s, p) }

  pure def a(n: int): Element = { from: "a", nth: n }
  pure def b(n: int): Element = { from: "b", nth: n }

  action opened(perProducer: int, total: int): bool =
    all { s' = start(perProducer, total), waiting' = List(), lost' = Set() }
  action connects(p: str): bool = change(ask(join(s, p), p), waiting)

  // HubSpec.scala:48-54.
  run elementsArriveInTheirOrderTest =
    opened(2, 0).then(connects("a")).then(connects("b"))
      .then(giveOf("a")).then(giveOf("b")).then(askOf(2))
      .then(hubDelivers).then(hubDelivers)
      .expect(s.observed.received == List(a(0), b(0)) and invariant)

  // HubSpec.scala:102-153: three elements, then two more, then two more.
  run portionsOfHalfTheBufferTest =
    opened(3, 0).then(connects("a"))
      .then(giveOf("a")).then(askAgain("a")).then(giveOf("a")).then(askAgain("a")).then(giveOf("a"))
      .expect(invariant and quiet and s.observed.asking == Set())
      .then(askOf(1)).then(hubDelivers).expect(invariant and quiet and s.observed.asking == Set())
      .then(askOf(1)).then(hubDelivers)
      .then(askAgain("a")).then(giveOf("a")).then(askAgain("a")).then(giveOf("a"))
      .expect(invariant and quiet and s.observed.asking == Set())
      .then(askOf(1)).then(hubDelivers).expect(invariant and quiet and s.observed.asking == Set())
      .then(askOf(1)).then(hubDelivers).then(askAgain("a"))
      .expect(invariant and quiet and s.observed.received.length() == 4 and s.given.length() == 5)

  // HubSpec.scala:155-250.
  run fullHubRefusesNewcomersTest =
    opened(2, 1).then(connects("a")).then(giveOf("a")).then(joinOf("b")).then(refuse("b"))
      .expect(invariant and s.observed.cancelled == Set("b"))
      .then(askAgain("a")).then(giveOf("a")).expect(invariant and quiet)
      .then(askOf(2)).then(hubDelivers).then(hubDelivers)
      .then(joinOf("c")).then(takeOn("c")).then(askAgain("a"))
      .expect(invariant and quiet and s.observed.asking == Set("a", "c"))

  // HubSpec.scala:308-319.
  run producersComeAndGoTest =
    opened(1, 0).then(askOf(2)).then(connects("a")).then(giveOf("a")).then(hubDelivers)
      .then(finishOf("a")).expect(invariant and quiet and s.observed.end == Open)
      .then(joinOf("b")).then(takeOn("b")).then(giveOf("b")).then(hubDelivers)
      .expect(s.observed.received == List(a(0), b(0)) and invariant)

  // HubSpec.scala:321-330.
  run elementsOfAFailedProducerArriveTest =
    opened(1, 0).then(connects("a")).then(giveOf("a")).then(finishOf("a")).then(askOf(2))
      .then(hubDelivers)
      .expect(invariant and quiet and s.observed.received == List(a(0)) and s.observed.end == Open)

  // HubSpec.scala:332-367.
  run drainWaitsForEverythingTest =
    opened(2, 0).then(connects("a")).then(giveOf("a")).then(askAgain("a"))
      .then(drainIsCalled).then(drainBegins).then(giveOf("a")).then(finishOf("a"))
      .expect(invariant and quiet and s.observed.end == Open)
      .then(askOf(2)).then(hubDelivers).then(hubDelivers)
      .expect(invariant and quiet and s.observed.end == Open)
      .then(askOf(1)).expect(not(quiet))
      .then(hubCompletes).expect(invariant and quiet and s.observed.end == Completed)

  // HubSpec.scala:369-408.
  run drainRefusesNewcomersTest =
    opened(1, 0).then(connects("a")).then(askOf(1)).then(drainIsCalled).then(drainBegins)
      .then(joinOf("b")).then(refuse("b"))
      .expect(invariant and quiet and
        s.observed.cancelled == Set("b") and s.observed.asking == Set("a"))

  // HubSpec.scala:410-418.
  run unusedHubCompletesAtOnceTest =
    opened(1, 0).then(drainIsCalled).then(drainBegins).then(hubCompletes)
      .expect(invariant and quiet and not(consumerWaits(s)) and s.observed.end == Completed)

  run newcomerDuringTheCallTest =
    opened(1, 0).then(drainIsCalled).then(joinOf("a")).then(takeOn("a")).then(drainBegins)
      .expect(invariant and quiet and s.observed.asking == Set("a"))

  // The producer looked for the drain before it began, and registers after the hub has looked for
  // producers. The hub does that when the drain begins, if none ever connected or the consumer waits.
  run newcomerAfterTheLastLookTest =
    opened(1, 0).then(drainIsCalled).then(joinOf("a")).then(drainBegins)
      .then(change(ask(s, "a"), waiting)).then(change(endWith(s, Completed), waiting))
      .expect(invariant and not(quiet) and s.late == Set("a"))
      .then(release("a")).expect(invariant and quiet)

  run newcomerWhileTheConsumerWaitsTest =
    opened(1, 0).then(connects("a")).then(askOf(1)).then(finishOf("a")).then(drainIsCalled)
      .then(joinOf("b")).then(drainBegins).then(change(ask(s, "b"), waiting)).then(giveOf("b"))
      .then(change(endWith(s, Completed), List()))
      .expect(invariant and s.late == Set("b"))

  // The consumer has left, and the hub does not know it yet.
  run newcomerBeforeTheEndTest =
    opened(1, 0).then(consumerCancels).then(joinOf("a")).then(takeOn("a")).then(hubCloses)
      .expect(invariant and not(quiet))
      .then(release("a")).expect(invariant and quiet)

  // A producer may see the end of the hub before the consumer does.
  run producerSeesTheEndFirstTest =
    opened(1, 0).then(drainIsCalled).then(joinOf("a")).then(drainBegins)
      .then(change(ask(s, "a"), waiting)).then(change(close(s), waiting)).then(release("a"))
      .expect(invariant and not(quiet))
      .then(hubCompletes).expect(invariant and quiet)

  // HubSpec.scala:56-63 and 75-100.
  run endReleasesEveryProducerTest =
    opened(1, 0).then(connects("a")).then(connects("b")).then(finishOf("b")).then(consumerCancels)
      .expect(not(quiet)).then(hubCloses).expect(not(quiet))
      .then(release("a")).expect(invariant and quiet and s.observed.cancelled == Set("a"))
      .then(joinOf("c")).then(refuse("c"))
      .expect(invariant and quiet and s.observed.cancelled == Set("a", "c"))

  run deliverBugNewestFirstTest =
    opened(2, 0).then(connects("a")).then(connects("b")).then(giveOf("a")).then(giveOf("b"))
      .then(askOf(1)).then(deliverBugNewestFirst)
      .expect(not(firstComeFirstServed(s)))

  run deliverBugTwiceTest =
    opened(1, 0).then(connects("a")).then(giveOf("a")).then(askOf(2)).then(deliverBugTwice)
      .expect(invariant).then(hubDelivers)
      .expect(not(firstComeFirstServed(s)))

  run deliverBugUnaskedTest =
    opened(1, 0).then(connects("a")).then(giveOf("a")).then(deliverBugUnasked)
      .expect(firstComeFirstServed(s) and not(consumerSetsThePace(s, quiet)))

  run askBugWithoutRoomTest =
    opened(1, 0).then(connects("a")).then(giveOf("a")).then(askBugWithoutRoom)
      .expect(not(producerBufferKept(s, quiet)))

  run askBugForgetsProducerTest =
    opened(1, 0).then(connects("a")).then(giveOf("a")).then(askBugForgetsProducer).then(askOf(1))
      .then(hubDelivers)
      .expect(quiet and not(producerBufferKept(s, quiet)))

  run failBugDropsWhatWaitsTest =
    opened(1, 0).then(connects("a")).then(giveOf("a")).then(failBugDropsWhatWaits).then(askOf(1))
      .expect(quiet and not(consumerSetsThePace(s, quiet)))

  run failBugIsNotNoticedTest =
    opened(1, 0).then(connects("a")).then(askOf(1)).then(failBugIsNotNoticed)
      .then(drainIsCalled).then(drainBegins)
      .expect(quiet and not(drainEnds(s, quiet)))

  run failBugReachesConsumerTest =
    opened(1, 0).then(connects("a")).then(failBugReachesConsumer)
      .expect(not(onlyADrainEnds(s)))

  run joinBugRefusedWithoutReasonTest =
    opened(1, 0).then(joinOf("a")).then(joinBugRefusedWithoutReason)
      .expect(not(newcomersAreDecided(s, quiet)))

  run joinBugTakenOnDuringTheDrainTest =
    opened(1, 0).then(connects("a")).then(drainIsCalled).then(drainBegins).then(joinOf("b"))
      .then(joinBugTakenOnTooLate)
      .expect(not(newcomersAreDecided(s, quiet)))

  run joinBugTakenOnAfterTheEndTest =
    opened(1, 0).then(consumerCancels).then(hubCloses).then(joinOf("a")).then(joinBugTakenOnTooLate)
      .expect(not(newcomersAreDecided(s, quiet)))

  run joinBugIgnoresTotalTest =
    opened(1, 1).then(connects("a")).then(giveOf("a")).then(joinOf("b")).then(joinBugIgnoresTotal)
      .expect(not(newcomersAreDecided(s, quiet)))

  run joinBugIsNotNoticedTest =
    opened(1, 0).then(joinOf("a")).then(joinBugIsNotNoticed)
      .expect(quiet and not(newcomersAreDecided(s, quiet)))

  run totalBugCancelsConnectedTest =
    opened(2, 1).then(connects("a")).then(giveOf("a")).then(totalBugCancelsConnected)
      .expect(not(newcomersAreDecided(s, quiet)))

  run completeBugWithoutDrainTest =
    opened(1, 0).then(connects("a")).then(finishOf("a")).then(askOf(1)).then(completeBugWithoutDrain)
      .expect(not(onlyADrainEnds(s)))

  run drainBugIsNotNoticedTest =
    opened(1, 0).then(connects("a")).then(drainIsCalled).then(drainBugIsNotNoticed)
      .expect(quiet and not(drainEnds(s, quiet)))

  run drainBugIgnoresConnectedTest =
    opened(1, 0).then(connects("a")).then(askOf(1)).then(drainIsCalled).then(drainBegins)
      .then(drainBugIgnoresConnected)
      .expect(not(onlyADrainEnds(s)))

  run drainBugDropsWhatWaitsTest =
    opened(1, 0).then(connects("a")).then(giveOf("a")).then(finishOf("a")).then(drainIsCalled)
      .then(drainBegins).then(drainBugDropsWhatWaits)
      .expect(not(onlyADrainEnds(s)))

  run drainBugCompletesUnaskedTest =
    opened(1, 0).then(connects("a")).then(drainIsCalled).then(drainBegins).then(finishOf("a"))
      .then(drainBugCompletesUnasked)
      .expect(not(onlyADrainEnds(s)))

  // The hub has asked `b` before the consumer asked again, so `b` is in its queue.
  run drainBugOverlooksNewcomerTest =
    opened(1, 0).then(connects("a")).then(giveOf("a")).then(askOf(1)).then(hubDelivers)
      .then(finishOf("a")).then(drainIsCalled).then(joinOf("b")).then(drainBegins)
      .then(change(ask(s, "b"), waiting)).then(giveOf("b")).then(askOf(1))
      .then(drainBugOverlooksNewcomer)
      .expect(not(onlyADrainEnds(s)))

  // The hub serves a newcomer that came late, and then ends as if it did not know it.
  run drainBugForgetsNewcomerTest =
    opened(1, 0).then(connects("a")).then(askOf(2)).then(finishOf("a")).then(drainIsCalled)
      .then(joinOf("b")).then(drainBegins).then(change(ask(s, "b"), waiting))
      .then(giveOf("b")).then(hubDelivers).then(askAgain("b")).then(giveOf("b"))
      .expect(invariant).then(drainBugOverlooksNewcomer)
      .expect(not(onlyADrainEnds(s)))

  run completeBugIsNotToldTest =
    opened(1, 0).then(drainIsCalled).then(drainBegins).then(completeBugIsNotTold)
      .expect(quiet and not(drainEnds(s, quiet)))

  run closeBugWithoutReasonTest =
    opened(1, 0).then(connects("a")).then(closeBugWithoutReason)
      .expect(not(onlyADrainEnds(s)))

  run closeBugIsNotNoticedTest =
    opened(1, 0).then(connects("a")).then(consumerCancels).then(closeBugIsNotNoticed)
      .expect(quiet and not(everyProducerIsReleased(s, quiet)))

  run endBugForgetsProducerTest =
    opened(1, 0).then(connects("a")).then(consumerCancels).then(hubCloses).then(endBugForgetsProducer)
      .expect(quiet and not(everyProducerIsReleased(s, quiet)))
}
