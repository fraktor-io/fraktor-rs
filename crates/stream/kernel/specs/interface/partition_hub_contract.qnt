// spec-kind: interface

// What users can rely on from a PartitionHub: one producer, and a function that sends each element to
// one of the consumers.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
// - Hub.scala is stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala.
// - HubSpec.scala is stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HubSpec.scala.
// - stream-dynamic.md is docs/src/main/paradox/stream/stream-dynamic.md.
//
// What another model imports: the module `partition_hub_rules`, and `stream_hub_types` for the types
// that the hubs share.
//
//   import stream_hub_types.* from "./partition_hub_contract"
//   import partition_hub_rules.* from "./partition_hub_contract"
//
// 1. Carry one more variable, `var s: Contract`, which starts as `start(..)` with the two settings.
// 2. Tell it what happens, with the functions under "What users do" and "What the hub does", in the
//    order in which the hub handles it. A step in which nothing of this happens keeps `s`. Pass the
//    elements that your own queues give out and the queue sizes that your own hub shows, never those
//    that `s` expects. A consumer joins when its registration enters the list of the hub.
// 3. Check `contractHolds(s, quiet)`. `quiet` says that your system has no step left, whatever users
//    have still to do. Write it from the conditions of your own steps.
//
// `partition_hub_contract` below uses the rules in this way.
//
// The hub is an actor in all but name. It handles one signal after the other (sequential processing),
// and every rule is about that order. To join and to leave are messages: nobody waits for the hub (fire
// and forget). A consumer that fails is removed and the others go on (let it crash). How elements
// travel from the hub to the consumers is not visible, and so not stated here.
//
// The promises. "Code" marks what Pekko's code does and no document says.
//
// - `partitionerIsCalled`. The partitioner is called once for each element, in their order:
//   Hub.scala:1348-1359, HubSpec.scala:816-851. It is never called while no consumer is attached
//   (Hub.scala:1033-1034, stream-dynamic.md:239-240) or before `startAfterNrOfConsumers` are
//   (Hub.scala:1035-1037 and 1411-1418). Until then the elements wait. It is shown the attached
//   consumers (Hub.scala:1112-1115) and how many elements wait for each: Hub.scala:1102-1110 and
//   1314-1315, HubSpec.scala:853-863. The identifiers ascend, in the order in which the streams of the
//   consumers were materialized: Hub.scala:1404-1406 and 1494-1504 (code), HubSpec.scala:816-851.
// - `elementsGoToTheChosen`. An element goes to the consumer that the partitioner has chosen and to
//   nobody else, once, and each consumer gets its elements in order: Hub.scala:998-999, 1031-1033 and
//   1348-1359, HubSpec.scala:799-930. A negative answer drops the element: Hub.scala:1068-1069,
//   HubSpec.scala:1055-1065. What waits for a consumer that leaves is gone: Hub.scala:1422-1425 (code).
// - `consumersSetThePace`. A consumer gets an element only when it asks for one, and then as soon as
//   there is one: Hub.scala:1361-1368, 1391-1398 and 1537-1567, HubSpec.scala:865-898.
// - `bufferLimitsTheProducer`. The producer is asked only while fewer than `bufferSize` elements wait
//   in total: Hub.scala:1038-1039 and 1344-1346, stream-dynamic.md:208-210, HubSpec.scala:932-973. It
//   is asked again, if there is room, after each element that it gave, when a consumer has to wait,
//   when a consumer is attached, and when one leaves others behind: Hub.scala:1339-1342 and 1391-1429
//   (code). When the last one leaves a full buffer, the next consumer has to come first:
//   Hub.scala:1426-1427 (code). `startAfterNrOfConsumers` holds the producer back until that many are
//   attached, once: Hub.scala:1335-1336 and 1411-1420.
// - `newcomersAreAttached`. Consumers may join at any time: Hub.scala:1000-1001,
//   stream-dynamic.md:208. With one consumer the hub attaches all that have joined by then:
//   Hub.scala:1403-1409 (code).
// - `leaversAreRemoved`. A consumer that cancels, fails or has completed is removed, and the hub does
//   not cancel its producer for it: Hub.scala:1022-1023, 1422-1429 and 1552-1555.
// - `everybodyEnds`. When the producer completes, each attached consumer completes after its last
//   element: Hub.scala:1020-1021 and 1370-1381, HubSpec.scala:895-897 and 927-929. When the producer
//   fails, each consumer fails, also one that has not asked, and what waits is skipped:
//   Hub.scala:1019-1020 and 1433-1444, HubSpec.scala:975-1012. A consumer that joins after the end sees
//   the same end: Hub.scala:1021-1022 and 1521-1531, HubSpec.scala:1014-1053. When the stream of the
//   hub is stopped, every consumer ends: Hub.scala:1446-1477, HubSpec.scala:1067-1088.
// - `partitionerFailureEndsTheHub`. When the partitioner throws or names a consumer that is not
//   attached, the producer is cancelled and every consumer completes at once: Hub.scala:1210-1233 and
//   1446-1477 (code). Nothing else makes the hub cancel its producer.
//
// Where Pekko's documents and its code disagree. fraktor follows the code. All of this was run on the
// published pekko-stream 2.0.0.
//
// - The document says that all consumers complete when the producer has: Hub.scala:1020-1021. The code
//   tells only those that are attached at that moment: Hub.scala:1370-1381. A consumer that joins while
//   others still take the rest is attached, gets nothing, and does not complete. It keeps the hub open
//   until it leaves (Hub.scala:1422-1427), and so whoever joins meanwhile waits as well.
// - The document says that a consumer that is cancelled "is simply removed": Hub.scala:1022-1023. A
//   consumer that is cancelled before the hub has answered it, such as `Sink.cancelled`, is attached
//   with the next one that joins and stays for ever: Hub.scala:1403-1409, 1511-1515 and 1552-1555. The
//   partitioner is shown it. What it is sent fills the buffer for good. After the producer has
//   completed the hub never ends.
// - The document says that without consumers the hub "will not drop any elements":
//   stream-dynamic.md:209-210 and 216-218. The code drops them when the producer completes while nobody
//   is attached: the hub ends at once, and the next consumer only completes (Hub.scala:1370-1372).
// - The document says that "elements are buffered until this number of consumers have been connected":
//   Hub.scala:1035. The code does not even ask the producer before that: Hub.scala:1335-1336 and
//   1383-1386.
//
// Where Pekko promises less than one might expect:
//
// - When a consumer takes an element from a full buffer, the hub need not ask for more at once. It asks
//   when half the buffer, rounded up, was waiting just before: Hub.scala:1296 and 1479-1484. Two
//   consumers that take at the same time can both miss that moment: HubSpec.scala:996-1000. One that
//   takes while the hub still handles an element lets it ask earlier: Hub.scala:1339-1346. So the rules
//   let the hub ask as soon as there is room, and oblige it when a consumer has to wait. The system
//   below asks at half the buffer, as the code does when nothing else happens at the same time.
// - The queue sizes are a moving target: Hub.scala:1107-1108. The rules take a call of the partitioner
//   as one moment.
// - An element that was sent to a consumer just before the producer fails may or may not reach it.
// - After a stop of the hub's stream every consumer ends, but some complete and others fail. That
//   depends on where the producer runs: with the hub in one island consumers complete, behind an
//   asynchronous boundary they fail. `Stopped` stands for either.
//
// Changed on purpose: nothing a user can observe. The model leaves out
//
// - that each materialization of the Sink is a hub of its own with a partitioner of its own
//   (Hub.scala:1016-1017 and 1029-1030): this is one hub;
// - the partitioner of `sink`, which names a consumer by its place in the list (Hub.scala:1076-1086);
// - the checks of the settings (Hub.scala:1280-1282).
//
// How far the checks go. Apalache covers every walk of three steps from `init`, which may start with
// a consumer in place. `quint run` samples walks of 20 steps. The runs at the end play the longer
// scenarios and the broken versions.

// What the contracts of the three hubs, and the models of their insides, have in common. Each type is
// defined here only. A model that needs one imports this module by its name.
module stream_hub_types {
  // What a hub has told its one producer: Hub.scala:628-632 and 1383-1386. Only a partitioner that
  // fails, Hub.scala:1353, makes a hub cancel it.
  type Signal = NotAsked | Asked | Cancelled

  // How a stream has ended. `Stopped` is an end by completion or by failure, because the stream of the
  // hub was stopped: Hub.scala:813-852 and 1446-1477.
  type End = Open | Completed | Failed | Stopped

  // The consumer `who` got `element` after `place` others. Elements are numbered from zero in the order
  // in which they come to the hub. Each contract says what the number of a consumer is.
  type Delivery = { who: int, place: int, element: int }
}

// The contract as pure functions. This is the module to import.
module partition_hub_rules {
  import stream_hub_types.*

  // The last call of the partitioner: the element and what `ConsumerInfo` shows. `ascending` says that
  // the identifiers came in ascending order.
  type Shown = { id: int, queueSize: int }
  type Call = { element: int, consumers: Set[Shown], ascending: bool }

  // What can be seen from outside.
  type Observation = {
    producer: Signal,
    call: Call,
    // A consumer's number is its identifier.
    received: Set[Delivery],
    // Consumers whose stream has ended.
    completed: Set[int],
    failed: Set[int],
    stopped: Set[int],
  }

  // The partitioner has sent `element` to `who`.
  type Choice = { element: int, who: int }

  // Whether the hub asks the producer for its next element. `MayAsk`: the hub found the buffer full. It
  // asks if a consumer makes room while it still looks, and need not ask if one does so later.
  type Demand = MustNotAsk | MayAsk | MustAsk

  type Contract = {
    observed: Observation,
    // `bufferSize` and `startAfterNrOfConsumers`.
    buffer: int,
    startAfter: int,
    // What users have done. `given` counts the elements, `wanted` those that each consumer asked for.
    given: int,
    producerEnd: End,
    partitionerFailed: bool,
    joined: Set[int],
    left: Set[int],
    wanted: int -> int,
    // What the rules remember. Consumers that are attached to the hub, that it has removed, that know
    // of the hub, that left before they did, and that were attached when the producer completed.
    attached: Set[int],
    removed: Set[int],
    answered: Set[int],
    unanswered: Set[int],
    told: Set[int],
    // Consumers that had joined when another one was attached, and were not attached with it.
    passedOver: Set[int],
    // Somebody was attached after the hub had ended.
    attachedLate: bool,
    // Enough consumers were attached once.
    begun: bool,
    // For how many elements the partitioner has been called, whether one call was wrong, and its choices.
    partitioned: int,
    calledWrongly: bool,
    chosen: Set[Choice],
    // How many elements wait for each consumer, and how many it has got.
    size: int -> int,
    taken: int -> int,
    demand: Demand,
    // How the hub has ended for those that join now.
    over: End,
  }

  // `names` are the consumers that may join.
  pure def start(names: Set[int], startAfter: int, buffer: int): Contract = {
    observed: {
      producer: NotAsked, call: { element: -1, consumers: Set(), ascending: true },
      received: Set(), completed: Set(), failed: Set(), stopped: Set(),
    },
    buffer: buffer, startAfter: startAfter,
    given: 0, producerEnd: Open, partitionerFailed: false,
    joined: Set(), left: Set(), wanted: names.mapBy(_ => 0),
    attached: Set(), removed: Set(), answered: Set(), unanswered: Set(), told: Set(),
    passedOver: Set(), attachedLate: false,
    begun: false, partitioned: 0, calledWrongly: false, chosen: Set(),
    size: names.mapBy(_ => 0), taken: names.mapBy(_ => 0),
    demand: if (startAfter == 0) MustAsk else MustNotAsk,
    over: Open,
  }

  pure def queued(c: Contract): int = c.attached.fold(0, (n, k) => n + c.size.get(k))
  pure def hasRoom(c: Contract): bool = queued(c) + c.given - c.partitioned < c.buffer
  // The partitioner can be asked about the next element that waits for it.
  pure def callIsDue(c: Contract): bool = and {
    c.over == Open, c.producerEnd == Open, c.begun, c.attached != Set(), c.partitioned < c.given,
  }

  pure def hasEnded(c: Contract, who: int): bool =
    who.in(c.observed.completed) or who.in(c.observed.failed) or who.in(c.observed.stopped)
  pure def isGone(c: Contract, who: int): bool = who.in(c.left) or hasEnded(c, who)
  pure def waits(c: Contract, who: int): bool = c.wanted.get(who) > c.taken.get(who)
  pure def wasAttached(c: Contract, who: int): bool = who.in(c.attached) or who.in(c.removed)

  // The hub looks for room, after the partitioner has seen every element that it can see.
  pure def look(c: Contract): Contract =
    if (callIsDue(c)) c else { ...c, demand: if (hasRoom(c)) MustAsk else MayAsk }

  // A consumer that has to wait tells the hub.
  pure def tellIfWaiting(c: Contract, who: int): Contract =
    if (and {
      c.begun, who.in(c.attached), who.in(c.answered), waits(c, who), c.size.get(who) == 0,
    }) look(c)
    else c

  // What users do. A producer gives an element only when it is asked. The hub handles the end of its
  // stream after everything that the producer gave.
  pure def give(c: Contract): Contract = look({
    ...c, given: c.given + 1, demand: MustNotAsk, observed: { ...c.observed, producer: NotAsked },
  })

  pure def endProducer(c: Contract, end: End): Contract = {
    ...c, producerEnd: end, observed: { ...c.observed, producer: NotAsked },
    told: if (end == Completed) c.attached else c.told,
    calledWrongly: c.calledWrongly or callIsDue(c),
    over: if (c.over != Open or (end == Completed and c.attached != Set())) c.over else end,
  }
  // Somebody stops the stream in which the producer feeds the hub.
  pure def stopHub(c: Contract): Contract = {
    ...c, over: Stopped, observed: { ...c.observed, producer: NotAsked },
    producerEnd: if (c.producerEnd == Open) Stopped else c.producerEnd,
  }

  // The partitioner throws, or the hub does because the choice was a consumer that is not attached.
  pure def failPartitioner(c: Contract): Contract =
    { ...c, partitionerFailed: true, over: Completed }
  // The answer of the partitioner to the last call. A negative one drops the element.
  pure def choose(c: Contract, who: int): Contract =
    if (who < 0) look(c)
    else if (not(who.in(c.attached))) failPartitioner(c)
    else look({
      ...c, size: c.size.setBy(who, n => n + 1),
      chosen: c.chosen.union(Set({ element: c.partitioned - 1, who: who })),
    })

  // A consumer joins when its registration enters the list of the hub (Hub.scala:1521-1531). It leaves
  // when it cancels or fails, and wants nothing more.
  pure def join(c: Contract, who: int): Contract = { ...c, joined: c.joined.union(Set(who)) }
  pure def askFor(c: Contract, who: int, more: int): Contract = {
    val after = { ...c, wanted: c.wanted.setBy(who, n => n + more) }
    if (waits(c, who)) after else tellIfWaiting(after, who)
  }
  pure def leave(c: Contract, who: int): Contract = {
    ...c, left: c.left.union(Set(who)), wanted: c.wanted.set(who, c.taken.get(who)),
    unanswered: if (who.in(c.answered)) c.unanswered else c.unanswered.union(Set(who)),
  }

  // What the hub does. It calls the partitioner, and `choose` or `failPartitioner` follows.
  pure def callPartitioner(c: Contract, call: Call): Contract = {
    val isRight = and {
      callIsDue(c), c.passedOver == Set(),
      call == {
        element: c.partitioned, ascending: true,
        consumers: c.attached.map(k => { id: k, queueSize: c.size.get(k) }),
      },
    }
    {
      ...c, partitioned: c.partitioned + 1, observed: { ...c.observed, call: call },
      calledWrongly: c.calledWrongly or not(isRight),
    }
  }

  // The hub attaches everybody who has joined by then.
  pure def attach(c: Contract, who: int): Contract = {
    val attached = c.attached.union(Set(who))
    val after = {
      ...c, attached: attached, begun: c.begun or attached.size() >= c.startAfter,
      passedOver: c.joined.filter(k => k != who and not(wasAttached(c, k))),
      attachedLate: c.attachedLate or c.over != Open,
    }
    if (after.begun) look(after) else after
  }
  // The consumer knows of the hub. It gets nothing before.
  pure def answer(c: Contract, who: int): Contract = {
    val after = { ...c, answered: c.answered.union(Set(who)) }
    if (after.begun and who.in(after.attached)) look(after) else after
  }

  // Nobody looks for room when the last consumer is gone.
  pure def remove(c: Contract, who: int): Contract = {
    val left = c.attached.exclude(Set(who))
    val after = {
      ...c, attached: left, removed: c.removed.union(Set(who)), size: c.size.set(who, 0),
      over: if (left == Set() and c.producerEnd == Completed) Completed else c.over,
    }
    if (left != Set() and c.begun) look(after)
    else if (left == Set() and c.demand == MayAsk and c.observed.producer != Asked)
      { ...after, demand: MustNotAsk }
    else after
  }

  pure def ask(c: Contract): Contract = { ...c, observed: { ...c.observed, producer: Asked } }
  pure def cancel(c: Contract): Contract =
    { ...c, observed: { ...c.observed, producer: Cancelled } }

  pure def deliver(c: Contract, who: int, element: int): Contract = tellIfWaiting({
    ...c, taken: c.taken.setBy(who, n => n + 1), size: c.size.setBy(who, n => n - 1),
    observed: {
      ...c.observed, received:
        c.observed.received.union(Set({ who: who, place: c.taken.get(who), element: element })),
    },
  }, who)

  pure def conclude(c: Contract, who: int, end: End): Contract = {
    ...c, observed: {
      ...c.observed,
      completed: if (end == Completed) c.observed.completed.union(Set(who)) else c.observed.completed,
      failed: if (end == Failed) c.observed.failed.union(Set(who)) else c.observed.failed,
      stopped: if (end == Stopped) c.observed.stopped.union(Set(who)) else c.observed.stopped,
    },
  }

  // The promises.
  pure def partitionerIsCalled(c: Contract, quiet: bool): bool =
    not(c.calledWrongly) and (quiet implies not(callIsDue(c)))

  // Whatever was chosen for a consumer earlier has reached it earlier.
  pure def elementsGoToTheChosen(c: Contract): bool = c.observed.received.forall(d => and {
    { element: d.element, who: d.who }.in(c.chosen), d.who.in(c.answered),
    c.observed.received.forall(e => e.element == d.element implies e == d),
    c.chosen.forall(w => (w.who == d.who and w.element < d.element) implies
      c.observed.received.exists(e => e.element == w.element and e.place < d.place)),
  })

  pure def consumersSetThePace(c: Contract, quiet: bool): bool = and {
    c.joined.forall(k => c.taken.get(k) <= c.wanted.get(k)),
    quiet implies c.attached.forall(k => (not(isGone(c, k)) and waits(c, k)) implies c.size.get(k) == 0),
  }

  pure def bufferLimitsTheProducer(c: Contract, quiet: bool): bool = and {
    c.observed.producer == Asked implies (hasRoom(c) and c.demand != MustNotAsk),
    (quiet and c.over == Open and c.producerEnd == Open and c.demand == MustAsk) implies
      c.observed.producer == Asked,
  }

  pure def newcomersAreAttached(c: Contract, quiet: bool): bool = and {
    not(c.attachedLate),
    (quiet and c.over == Open) implies and {
      c.passedOver == Set(),
      c.joined.forall(k => k.in(c.left) or (wasAttached(c, k) and k.in(c.answered))),
    },
  }

  pure def leaversAreRemoved(c: Contract, quiet: bool): bool = and {
    c.unanswered.forall(k => not(k.in(c.removed))),
    (quiet and c.over == Open) implies
      c.attached.forall(k => isGone(c, k) implies k.in(c.unanswered)),
  }

  // The producer has completed, and the consumer was told so after its last element.
  pure def mayComplete(c: Contract, who: int): bool = and {
    who.in(c.told), who.in(c.answered), waits(c, who), c.size.get(who) == 0,
  }

  pure def everybodyEnds(c: Contract, quiet: bool): bool = and {
    c.observed.completed.forall(k => c.over == Completed or mayComplete(c, k)),
    c.observed.failed != Set() implies c.over == Failed,
    c.observed.stopped != Set() implies c.over == Stopped,
    quiet implies c.joined.forall(k =>
      (c.over != Open or mayComplete(c, k)) implies isGone(c, k)),
  }

  pure def partitionerFailureEndsTheHub(c: Contract, quiet: bool): bool = and {
    c.observed.producer == Cancelled implies c.partitionerFailed,
    (quiet and c.partitionerFailed and c.producerEnd == Open) implies
      c.observed.producer == Cancelled,
  }

  pure def contractHolds(c: Contract, quiet: bool): bool = and {
    partitionerIsCalled(c, quiet),
    elementsGoToTheChosen(c),
    consumersSetThePace(c, quiet),
    bufferLimitsTheProducer(c, quiet),
    newcomersAreAttached(c, quiet),
    leaversAreRemoved(c, quiet),
    everybodyEnds(c, quiet),
    partitionerFailureEndsTheHub(c, quiet),
  }
}

// The simplest system that keeps the contract. It is one actor: it finishes one signal before the next.
module partition_hub_contract {
  import stream_hub_types.*
  import partition_hub_rules.*

  pure val Consumers = Set(0, 1, 2)
  pure val Producer = -1
  pure val MaxElements = 5
  pure val MaxWanted = 5

  var s: Contract
  // The elements that wait for their consumers.
  var waiting: Set[Choice]
  // A consumer has taken an element when half the buffer was waiting. The hub has not asked yet.
  var halfTaken: bool
  // Those of which this system has lost track: consumers, or the producer with what it gave. Only a
  // broken version loses one.
  var lost: Set[int]

  // A consumer that is attached from the start, so that a few steps lead to every kind of end.
  pure def withFirst(c: Contract, more: int): Contract =
    askFor(answer(attach(join(c, 0), 0), 0), 0, more)

  action init = {
    nondet buffer = Set(1, 2, 3).oneOf()
    nondet startAfter = Set(0, 1, 2).oneOf()
    nondet more = Set(-1, 0, 2).oneOf()
    val fresh = start(Consumers, startAfter, buffer)
    val opened = if (more < 0) fresh else withFirst(fresh, more)
    all {
      s' = if (opened.demand == MustAsk) ask(opened) else opened,
      waiting' = Set(),
      halfTaken' = false,
      lost' = Set(),
    }
  }

  val canCall = callIsDue(s) and not(Producer.in(lost))
  val canAsk = and {
    s.over == Open, s.producerEnd == Open, s.observed.producer == NotAsked, not(callIsDue(s)),
    s.demand == MustAsk or halfTaken, not(Producer.in(lost)),
  }
  // The hub has not finished with a signal that came before.
  val isBusy = canCall or canAsk

  val pending = s.joined.filter(k => not(wasAttached(s, k)) and not(k.in(lost)))
  val canAttach = s.over == Open and not(isBusy) and pending.exists(k => not(k.in(s.left)))
  val canRemove = s.attached.filter(k => and {
    s.over == Open, not(isBusy), isGone(s, k), not(k.in(s.unanswered)), not(k.in(lost)),
  })
  // The oldest element of each consumer that waits for one.
  val canDeliver = waiting.filter(w => and {
    s.over == Open, not(isGone(s, w.who)), waits(s, w.who), not(w.who.in(lost)),
    waiting.forall(v => v.who == w.who implies w.element <= v.element),
  })
  val canConclude = s.joined.filter(k =>
    not(isGone(s, k)) and not(k.in(lost)) and (s.over != Open or mayComplete(s, k)))
  val canCancel = and {
    s.partitionerFailed, s.producerEnd == Open, s.observed.producer != Cancelled, not(Producer.in(lost)),
  }
  val quiet = and {
    not(isBusy), not(canAttach), canRemove == Set(), canDeliver == Set(), canConclude == Set(),
    not(canCancel),
  }

  action changeTo(after: Contract, left: Set[Choice]): bool =
    all { s' = after, waiting' = left, halfTaken' = halfTaken, lost' = lost }
  action change(after: Contract): bool = changeTo(after, waiting)
  action changeAndLose(after: Contract, who: int): bool =
    all { s' = after, waiting' = waiting, halfTaken' = halfTaken, lost' = lost.union(Set(who)) }

  // What the hub does by itself. All that wait to be attached are attached together.
  action attachmentOf(who: Set[int]): bool = change(who.fold(s, (c, k) => answer(attach(c, k), k)))
  action hubAttaches = all { canAttach, attachmentOf(pending) }

  action removalOf(who: int): bool =
    all { who.in(canRemove), changeTo(remove(s, who), waiting.filter(w => w.who != who)) }
  action hubRemoves = { nondet who = canRemove.oneOf() removalOf(who) }

  action hubAsks =
    all { canAsk, s' = ask(s), waiting' = waiting, halfTaken' = false, lost' = lost }
  action hubCancels = all { canCancel, change(cancel(s)) }

  action deliveryOf(w: Choice): bool = all {
    s' = deliver(s, w.who, w.element), waiting' = waiting.exclude(Set(w)), lost' = lost,
    halfTaken' =
      (s.observed.producer == NotAsked and (halfTaken or queued(s) == (s.buffer + 1) / 2)),
  }
  action hubDelivers = { nondet w = canDeliver.oneOf() deliveryOf(w) }

  action endOf(who: int): bool = all {
    who.in(canConclude), change(conclude(s, who, if (s.over == Open) Completed else s.over)),
  }
  action hubConcludes = { nondet who = canConclude.oneOf() endOf(who) }

  // The hub calls the partitioner, and the partitioner answers.
  def shown(who: Set[int]): Set[Shown] =
    who.map(k => { id: k, queueSize: waiting.filter(w => w.who == k).size() })
  val rightCall = { element: s.partitioned, consumers: shown(s.attached), ascending: true }
  val called = callPartitioner(s, rightCall)

  action routeTo(who: int): bool = all {
    canCall, who.in(s.attached),
    changeTo(choose(called, who), waiting.union(Set({ element: s.partitioned, who: who }))),
  }
  action partitionerChooses = { nondet who = s.attached.oneOf() routeTo(who) }
  action partitionerDrops = all { canCall, change(choose(called, -1)) }
  action routeToStranger(who: int): bool =
    all { canCall, not(who.in(s.attached)), change(choose(called, who)) }
  action partitionerNamesStranger = { nondet who = Consumers.oneOf() routeToStranger(who) }
  action partitionerThrows = all { canCall, change(failPartitioner(called)) }

  // What users do. The hub gets it when it has finished with the element before.
  action givesOne = all { s.observed.producer == Asked, change(give(s)) }
  action producerGives = all { s.given < MaxElements, givesOne }
  val canEnd = s.over == Open and s.producerEnd == Open and not(callIsDue(s))
  action producerCompletes = all { canEnd, change(endProducer(s, Completed)) }
  action producerFails = all { canEnd, change(endProducer(s, Failed)) }
  action hubIsStopped = all { s.over == Open, not(callIsDue(s)), change(stopHub(s)) }

  val newcomer = s.joined.size()
  action consumerJoins = all { newcomer < Consumers.size(), change(join(s, newcomer)) }
  // `Sink.cancelled`, for example. The hub has not answered it when it leaves.
  action cancelledConsumerJoins =
    all { newcomer < Consumers.size(), change(leave(join(s, newcomer), newcomer)) }

  val present = s.joined.filter(k => not(isGone(s, k)))
  action askOf(who: int, more: int): bool = all { who.in(present), change(askFor(s, who, more)) }
  action consumerAsks = {
    nondet who = present.oneOf()
    nondet more = Set(1, 2).oneOf()
    all { s.wanted.get(who) < MaxWanted, askOf(who, more) }
  }
  action leaveOf(who: int): bool = all { who.in(present), change(leave(s, who)) }
  action consumerCancels = { nondet who = present.oneOf() leaveOf(who) }
  action consumerFails = { nondet who = present.oneOf() leaveOf(who) }

  // The choices are nested, so that few of the random walks end soon.
  action step = any {
    hubAttaches, hubRemoves, hubAsks, hubDelivers, hubConcludes, hubCancels,
    any { partitionerChooses, any { partitionerDrops, any { partitionerNamesStranger, partitionerThrows } } },
    producerGives, consumerAsks, any {
      consumerJoins, any {
        consumerCancels, consumerFails, cancelledConsumerJoins,
        any { producerCompletes, producerFails, hubIsStopped },
      },
    },
  }

  // Nobody acts. A replay looks here whether the hub has really no step left, also at the end of a walk.
  action nobodyActs = all { quiet, change(s) }

  // The part of `step` with one possible outcome: users act only when the hub has no step left. It
  // never ends, because nobody has to act.
  action settledStep = any {
    hubAttaches, hubRemoves, hubAsks, hubDelivers, hubConcludes, hubCancels,
    any { partitionerChooses, any { partitionerDrops, any { partitionerNamesStranger, partitionerThrows } } },
    all {
      quiet,
      any {
        producerGives, consumerAsks, any {
          consumerJoins, any {
            consumerCancels, consumerFails, cancelledConsumerJoins,
            any { producerCompletes, producerFails, hubIsStopped, nobodyActs },
          },
        },
      },
    },
  }

  val invariant = contractHolds(s, quiet)

  // Broken versions. None is part of `step`; each run below names what catches it.
  // The partitioner is called while nobody is attached, or before enough consumers are.
  action callBugTooEarly = all {
    s.partitioned < s.given, not(callIsDue(s)), s.over == Open, change(choose(called, -1)),
  }

  action callBugForgetsElement = all { canCall, changeAndLose(s, Producer) }

  action wrongCall(call: Call): bool = all { canCall, change(choose(callPartitioner(s, call), -1)) }
  action callBugSkipsOne = wrongCall({ ...rightCall, element: s.partitioned + 1 })
  action callBugReversesTheOrder = wrongCall({ ...rightCall, ascending: false })
  action callBugShowsNoSizes =
    wrongCall({ ...rightCall, consumers: s.attached.map(k => { id: k, queueSize: 0 }) })
  // What the document says: the partitioner does not see a consumer that was cancelled.
  action callBugHidesTheCancelled =
    wrongCall({ ...rightCall, consumers: shown(s.attached.exclude(s.left)) })

  action routeBugToAnother(who: int, other: int): bool = all {
    canCall, who != other,
    changeTo(choose(called, who), waiting.union(Set({ element: s.partitioned, who: other }))),
  }

  // The hub drops an element for a consumer that is not attached, and goes on.
  action routeBugIgnoresStranger = {
    nondet who = Consumers.exclude(s.attached).oneOf()
    all {
      canCall, s' = choose(called, who), waiting' = waiting, halfTaken' = halfTaken,
      lost' = lost.union(s.attached).union(Set(Producer)),
    }
  }

  action deliverBugOvertakes = {
    nondet w = waiting.filter(v => waits(s, v.who) and not(v.in(canDeliver))).oneOf()
    deliveryOf(w)
  }

  action deliverBugKeepsIt = {
    nondet w = canDeliver.oneOf()
    change(deliver(s, w.who, w.element))
  }

  action deliverBugUnasked = {
    nondet w = waiting.filter(v => not(isGone(s, v.who)) and not(waits(s, v.who))).oneOf()
    deliveryOf(w)
  }

  // The hub does not wake this consumer.
  action deliverBugForgetsConsumer = {
    nondet w = canDeliver.oneOf()
    changeAndLose(s, w.who)
  }

  // What the document says: elements are buffered before enough consumers have come.
  action askBugBeforeTheStart = all {
    not(s.begun), s.producerEnd == Open, s.observed.producer == NotAsked, change(ask(s)),
  }

  action askBugWhileFull = all {
    s.begun, not(hasRoom(s)), s.producerEnd == Open, s.observed.producer == NotAsked, change(ask(s)),
  }

  action askBugAfterTheLastLeft = all {
    s.begun, s.attached == Set(), s.demand == MustNotAsk, s.producerEnd == Open, change(ask(s)),
  }

  action askBugForgetsProducer = all { canAsk, changeAndLose(s, Producer) }

  action attachBugForgetsNewcomer = {
    nondet who = pending.oneOf()
    changeAndLose(s, who)
  }

  // What the document says: the hub has nothing to do with a consumer that was cancelled.
  action attachBugPassesOver = all { canAttach, attachmentOf(pending.exclude(s.left)) }

  // What the document says: nothing that waits is dropped, although the producer has completed.
  action completeBugKeepsWhatWaits = all {
    s.over == Completed, s.partitioned < s.given, pending.exists(k => not(k.in(s.left))),
    attachmentOf(pending),
  }

  // What the document says: a consumer that was cancelled is simply removed.
  action removeBugCancelled = {
    nondet who = s.attached.filter(k => k.in(s.unanswered)).oneOf()
    changeTo(remove(s, who), waiting.filter(w => w.who != who))
  }

  action removeBugKeepsPlace = {
    nondet who = canRemove.oneOf()
    changeAndLose(s, who)
  }

  // What waited for the consumer goes to another one.
  action removeBugHandsOver(who: int, other: int): bool = all {
    who.in(canRemove),
    changeTo(remove(s, who), waiting.map(w => { ...w, who: if (w.who == who) other else w.who })),
  }

  // What the document says: when the producer has completed, all consumers complete.
  action completeBugEndsNewcomer = {
    nondet who = s.attached.exclude(s.told).oneOf()
    all { s.over == Open, s.producerEnd == Completed, change(conclude(s, who, Completed)) }
  }

  action completeBugDropsTheRest = {
    nondet who = canDeliver.map(w => w.who).oneOf()
    all { s.producerEnd == Completed, change(conclude(s, who, Completed)) }
  }

  // The consumer never hears of the end.
  action concludeBugForgetsConsumer = {
    nondet who = canConclude.oneOf()
    changeAndLose(s, who)
  }

  // The consumer sees another end than the hub has had.
  action concludeBugMixesUpTheEnds(end: End): bool = {
    nondet who = canConclude.oneOf()
    all { s.over != end, change(conclude(s, who, end)) }
  }

  action cancelBugForgetsProducer = all { canCancel, changeAndLose(s, Producer) }

  action cancelBugWithTheLastConsumer = all {
    s.attached.size() == 1, canRemove != Set(), s.producerEnd == Open,
    change(cancel(s.attached.fold(s, (c, k) => remove(c, k)))),
  }

  pure def got(who: int, elements: List[int]): Set[Delivery] =
    elements.indices().map(i => { who: who, place: i, element: elements[i] })

  action opened(startAfter: int, buffer: int): bool = all {
    s' = start(Consumers, startAfter, buffer), waiting' = Set(), halfTaken' = false, lost' = Set(),
  }
  // The next consumer joins and is attached, with whoever waits for that as well.
  action connects = change(pending.union(Set(newcomer))
    .fold(join(s, newcomer), (c, k) => answer(attach(c, k), k)))
  action deliveryTo(who: int): bool = all {
    canDeliver.exists(w => w.who == who),
    deliveryOf({ who: who, element: canDeliver.fold(0, (n, w) => if (w.who == who) w.element else n) }),
  }
  // The producer is asked if need be and gives an element, and the partitioner sends it to `who`.
  action arrivesFor(who: int): bool = all {
    canAsk or s.observed.producer == Asked, who.in(s.attached),
    s' = choose(callPartitioner(give(if (canAsk) ask(s) else s), rightCall), who),
    waiting' = waiting.union(Set({ element: s.partitioned, who: who })),
    halfTaken' = false, lost' = lost,
  }

  // HubSpec.scala:865-930 and 1055-1065.
  run elementsGoToTheChosenTest =
    opened(2, 3).then(connects).then(connects).then(askOf(0, 2)).then(askOf(1, 1))
      .then(arrivesFor(0)).then(deliveryTo(0)).then(arrivesFor(1)).then(deliveryTo(1))
      .then(hubAsks).then(givesOne).then(partitionerDrops).then(arrivesFor(0)).then(deliveryTo(0))
      .then(hubAsks)
      .expect(invariant and quiet and s.observed.received == got(0, List(0, 3)).union(got(1, List(1))))

  // HubSpec.scala:853-863.
  run partitionerSeesWhatWaitsTest =
    opened(0, 3).then(connects).then(connects).then(arrivesFor(0)).then(arrivesFor(0))
      .then(arrivesFor(1))
      .expect(invariant and quiet and s.observed.call.element == 2 and
        s.observed.call.consumers == Set({ id: 0, queueSize: 2 }, { id: 1, queueSize: 0 }))

  // HubSpec.scala:805-814.
  run nothingBeforeTheStartTest =
    opened(2, 2).then(connects).then(askOf(0, 1))
      .expect(invariant and quiet and s.observed.producer == NotAsked)
      .then(connects).then(arrivesFor(0)).then(deliveryTo(0)).then(hubAsks)
      .then(leaveOf(1)).then(removalOf(1)).then(arrivesFor(0)).then(hubAsks)
      .expect(invariant and quiet and s.given == 2)

  // A consumer that has left does not count.
  run leaverDoesNotCountForTheStartTest =
    opened(2, 2).then(connects).then(leaveOf(0)).then(removalOf(0)).then(connects)
      .expect(invariant and quiet and s.observed.producer == NotAsked)
      .then(connects).then(hubAsks).expect(invariant and quiet)

  run elementsWaitForTheFirstConsumerTest =
    opened(0, 2).then(hubAsks).then(givesOne).then(hubAsks).then(givesOne)
      .expect(invariant and quiet and s.partitioned == 0)
      .then(connects).then(routeTo(0)).then(routeTo(0))
      .then(askOf(0, 2)).then(deliveryTo(0)).then(deliveryTo(0)).then(hubAsks)
      .expect(invariant and quiet and s.observed.received == got(0, List(0, 1)))

  // HubSpec.scala:956-973.
  run oneConsumerHoldsTheOthersBackTest =
    opened(0, 1).then(connects).then(connects).then(askOf(1, 1)).then(arrivesFor(0))
      .expect(invariant and quiet and s.observed.producer == NotAsked)
      .then(askOf(0, 1)).then(deliveryTo(0)).then(arrivesFor(1)).then(deliveryTo(1)).then(hubAsks)
      .expect(invariant and quiet and s.observed.received == got(0, List(0)).union(got(1, List(1))))

  run hubAsksAtHalfABufferTest =
    opened(0, 3).then(connects).then(arrivesFor(0)).then(arrivesFor(0)).then(arrivesFor(0))
      .then(askOf(0, 1)).then(deliveryTo(0))
      .expect(invariant and quiet and s.observed.producer == NotAsked)
      .then(askOf(0, 1)).then(deliveryTo(0)).then(hubAsks).expect(invariant and quiet)

  // The consumer takes while the hub handles an element, so the hub finds room before half a buffer.
  run hubFindsRoomInARaceTest =
    opened(0, 3).then(connects).then(arrivesFor(0)).then(arrivesFor(0)).then(arrivesFor(0))
      .then(askOf(0, 1)).then(deliveryTo(0)).then(change(ask(s))).expect(contractHolds(s, true))

  run othersGoOnWithoutTheLeaverTest =
    opened(0, 1).then(connects).then(connects).then(arrivesFor(0)).then(leaveOf(0)).then(removalOf(0))
      .then(askOf(1, 1)).then(arrivesFor(1)).then(deliveryTo(1)).then(hubAsks)
      .expect(invariant and quiet and s.observed.received == got(1, List(1)))

  run hubWaitsForTheNextConsumerTest =
    opened(0, 1).then(connects).then(arrivesFor(0)).then(leaveOf(0)).then(removalOf(0))
      .expect(invariant and quiet and s.observed.producer == NotAsked)
      .then(connects).then(hubAsks).then(askOf(1, 1))
      .expect(invariant and quiet and s.observed.received == Set())

  // HubSpec.scala:895-897 and 1014-1041.
  run everybodyCompletesTest =
    opened(0, 2).then(connects).then(connects).then(arrivesFor(0)).then(arrivesFor(1))
      .then(producerCompletes).then(askOf(1, 2)).then(deliveryTo(1)).then(endOf(1)).then(removalOf(1))
      .expect(invariant and quiet and s.observed.completed == Set(1) and s.over == Open)
      .then(askOf(0, 1)).then(deliveryTo(0)).expect(invariant and quiet)
      .then(askOf(0, 1)).then(endOf(0)).then(removalOf(0)).then(consumerJoins).then(endOf(2))
      .expect(invariant and quiet and s.observed.completed == Consumers)

  run newcomerDuringTheDrainWaitsTest =
    opened(0, 1).then(connects).then(arrivesFor(0)).then(producerCompletes)
      .then(connects).then(askOf(1, 1)).expect(invariant and quiet)
      .then(askOf(0, 2)).then(deliveryTo(0)).then(endOf(0)).then(removalOf(0))
      .expect(invariant and quiet and s.observed.completed == Set(0) and s.over == Open)
      .then(leaveOf(1)).then(removalOf(1)).then(consumerJoins).then(endOf(2))
      .expect(invariant and quiet and s.observed.completed == Set(0, 2) and s.over == Completed)

  run cancelledConsumerStaysTest =
    opened(0, 1).then(hubAsks).then(cancelledConsumerJoins).expect(invariant and quiet)
      .then(consumerJoins).then(hubAttaches).then(givesOne).then(routeTo(0)).then(askOf(1, 1))
      .expect(invariant and quiet and s.observed.producer == NotAsked and
        s.observed.call.consumers == Set({ id: 0, queueSize: 0 }, { id: 1, queueSize: 0 }))
      .then(producerCompletes).then(endOf(1)).then(removalOf(1)).then(connects).then(askOf(2, 1))
      .expect(invariant and quiet and s.observed.completed == Set(1) and s.over == Open)

  // Nobody joins after the cancelled consumer, and so it is never attached.
  run onlyACancelledConsumerTest =
    opened(0, 1).then(hubAsks).then(cancelledConsumerJoins).then(producerCompletes)
      .then(consumerJoins).then(endOf(1))
      .expect(invariant and quiet and s.observed.completed == Set(1))

  run elementsAreLostWithNobodyAttachedTest =
    opened(0, 1).then(hubAsks).then(givesOne).then(producerCompletes).then(consumerJoins).then(endOf(0))
      .expect(invariant and quiet and s.partitioned == 0 and s.observed.completed == Set(0))

  // HubSpec.scala:975-1012 and 1043-1053.
  run failureReachesEverybodyTest =
    opened(0, 2).then(connects).then(arrivesFor(0)).then(producerFails).then(endOf(0))
      .then(consumerJoins).then(endOf(1))
      .expect(invariant and quiet and s.observed.failed == Set(0, 1) and s.observed.received == Set())

  // HubSpec.scala:1067-1088.
  run stopReachesEverybodyTest =
    opened(0, 2).then(connects).then(hubAsks).then(hubIsStopped).then(endOf(0))
      .then(consumerJoins).then(endOf(1))
      .expect(invariant and quiet and s.observed.stopped == Set(0, 1))

  run partitionerFailureEndsTheHubTest =
    opened(0, 2).then(connects).then(arrivesFor(0)).then(hubAsks).then(givesOne)
      .then(partitionerThrows).then(hubCancels).then(endOf(0)).then(consumerJoins).then(endOf(1))
      .expect(invariant and quiet and s.observed.completed == Set(0, 1) and s.observed.received == Set())

  run strangerEndsTheHubTest =
    opened(0, 1).then(connects).then(hubAsks).then(givesOne).then(routeToStranger(1))
      .then(hubCancels).then(endOf(0))
      .expect(invariant and quiet and s.observed.completed == Set(0))

  // A consumer that another one's registration has attached does not know of the hub yet. It gets
  // neither elements nor the end.
  run nothingBeforeTheAnswerTest =
    opened(0, 2).then(consumerJoins).then(change(attach(s, 0))).then(arrivesFor(0))
      .then(askOf(0, 2)).then(change(deliver(s, 0, 0))).expect(not(elementsGoToTheChosen(s)))
      .then(producerCompletes).expect(not(mayComplete(s, 0)))
      .then(change(answer(s, 0))).expect(elementsGoToTheChosen(s) and mayComplete(s, 0))

  run callBugTooEarlyTest =
    opened(0, 1).then(hubAsks).then(givesOne).then(callBugTooEarly)
      .expect(not(partitionerIsCalled(s, quiet)))

  run callBugForgetsElementTest =
    opened(0, 1).then(connects).then(hubAsks).then(givesOne).then(callBugForgetsElement)
      .expect(quiet and not(partitionerIsCalled(s, quiet)))

  run callBugSkipsOneTest =
    opened(0, 2).then(hubAsks).then(givesOne).then(hubAsks).then(givesOne).then(connects)
      .then(callBugSkipsOne)
      .expect(not(partitionerIsCalled(s, quiet)))

  run callBugReversesTheOrderTest =
    opened(2, 1).then(connects).then(connects).then(hubAsks).then(givesOne)
      .then(callBugReversesTheOrder)
      .expect(not(partitionerIsCalled(s, quiet)))

  run callBugShowsNoSizesTest =
    opened(0, 2).then(connects).then(arrivesFor(0)).then(hubAsks).then(givesOne)
      .then(callBugShowsNoSizes)
      .expect(not(partitionerIsCalled(s, quiet)))

  run callBugHidesTheCancelledTest =
    opened(0, 1).then(hubAsks).then(cancelledConsumerJoins).then(consumerJoins).then(hubAttaches)
      .then(givesOne).then(callBugHidesTheCancelled)
      .expect(not(partitionerIsCalled(s, quiet)))

  run routeBugToAnotherTest =
    opened(2, 1).then(connects).then(connects).then(askOf(1, 1)).then(hubAsks).then(givesOne)
      .then(routeBugToAnother(0, 1)).then(deliveryTo(1))
      .expect(not(elementsGoToTheChosen(s)))

  run routeBugIgnoresStrangerTest =
    opened(0, 2).then(connects).then(hubAsks).then(givesOne).then(routeBugIgnoresStranger)
      .expect(quiet and not(partitionerFailureEndsTheHub(s, quiet)) and not(everybodyEnds(s, quiet)))

  run deliverBugOvertakesTest =
    opened(0, 2).then(connects).then(arrivesFor(0)).then(arrivesFor(0)).then(askOf(0, 1))
      .then(deliverBugOvertakes)
      .expect(not(elementsGoToTheChosen(s)))

  run deliverBugKeepsItTest =
    opened(0, 1).then(connects).then(arrivesFor(0)).then(askOf(0, 2)).then(deliverBugKeepsIt)
      .then(deliveryTo(0))
      .expect(not(elementsGoToTheChosen(s)))

  run deliverBugUnaskedTest =
    opened(0, 1).then(connects).then(arrivesFor(0)).then(deliverBugUnasked)
      .expect(elementsGoToTheChosen(s) and not(consumersSetThePace(s, quiet)))

  run deliverBugForgetsConsumerTest =
    opened(0, 1).then(connects).then(askOf(0, 1)).then(arrivesFor(0)).then(deliverBugForgetsConsumer)
      .expect(quiet and not(consumersSetThePace(s, quiet)))

  run askBugBeforeTheStartTest =
    opened(1, 1).then(askBugBeforeTheStart)
      .expect(not(bufferLimitsTheProducer(s, quiet)))

  run askBugWhileFullTest =
    opened(0, 1).then(connects).then(arrivesFor(0)).then(askBugWhileFull)
      .expect(not(bufferLimitsTheProducer(s, quiet)))

  run askBugAfterTheLastLeftTest =
    opened(0, 1).then(connects).then(arrivesFor(0)).then(leaveOf(0)).then(removalOf(0))
      .then(askBugAfterTheLastLeft)
      .expect(not(bufferLimitsTheProducer(s, quiet)))

  run askBugForgetsProducerTest =
    opened(0, 1).then(askBugForgetsProducer)
      .expect(quiet and not(bufferLimitsTheProducer(s, quiet)))

  run attachBugForgetsNewcomerTest =
    opened(0, 1).then(hubAsks).then(consumerJoins).then(attachBugForgetsNewcomer)
      .expect(quiet and not(newcomersAreAttached(s, quiet)))

  run attachBugPassesOverTest =
    opened(0, 1).then(hubAsks).then(cancelledConsumerJoins).then(consumerJoins)
      .then(attachBugPassesOver)
      .expect(quiet and not(newcomersAreAttached(s, quiet)))

  run completeBugKeepsWhatWaitsTest =
    opened(0, 1).then(hubAsks).then(givesOne).then(producerCompletes).then(consumerJoins)
      .then(completeBugKeepsWhatWaits)
      .expect(not(newcomersAreAttached(s, quiet)))

  run removeBugCancelledTest =
    opened(0, 1).then(hubAsks).then(cancelledConsumerJoins).then(consumerJoins).then(hubAttaches)
      .then(removeBugCancelled)
      .expect(not(leaversAreRemoved(s, quiet)))

  run removeBugKeepsPlaceTest =
    opened(0, 1).then(connects).then(hubAsks).then(leaveOf(0)).then(removeBugKeepsPlace)
      .expect(quiet and not(leaversAreRemoved(s, quiet)))

  run removeBugHandsOverTest =
    opened(0, 1).then(connects).then(connects).then(arrivesFor(0)).then(leaveOf(0))
      .then(removeBugHandsOver(0, 1)).then(askOf(1, 1)).then(deliveryTo(1))
      .expect(not(elementsGoToTheChosen(s)))

  run completeBugEndsNewcomerTest =
    opened(0, 1).then(connects).then(arrivesFor(0)).then(producerCompletes).then(connects)
      .then(completeBugEndsNewcomer)
      .expect(not(everybodyEnds(s, quiet)))

  run completeBugDropsTheRestTest =
    opened(0, 1).then(connects).then(arrivesFor(0)).then(producerCompletes).then(askOf(0, 1))
      .then(completeBugDropsTheRest)
      .expect(not(everybodyEnds(s, quiet)))

  run concludeBugForgetsConsumerTest =
    opened(0, 1).then(connects).then(producerFails).then(concludeBugForgetsConsumer)
      .expect(quiet and not(everybodyEnds(s, quiet)))

  run failureLooksLikeCompletionTest =
    opened(0, 1).then(connects).then(producerFails).then(concludeBugMixesUpTheEnds(Completed))
      .expect(not(everybodyEnds(s, quiet)))

  run completionLooksLikeFailureTest =
    opened(0, 1).then(producerCompletes).then(consumerJoins).then(concludeBugMixesUpTheEnds(Failed))
      .expect(not(everybodyEnds(s, quiet)))

  run completionLooksLikeAStopTest =
    opened(0, 1).then(producerCompletes).then(consumerJoins).then(concludeBugMixesUpTheEnds(Stopped))
      .expect(not(everybodyEnds(s, quiet)))

  run cancelBugForgetsProducerTest =
    opened(0, 1).then(connects).then(hubAsks).then(givesOne).then(partitionerThrows)
      .then(cancelBugForgetsProducer).then(endOf(0))
      .expect(quiet and not(partitionerFailureEndsTheHub(s, quiet)))

  run cancelBugWithTheLastConsumerTest =
    opened(0, 1).then(connects).then(hubAsks).then(leaveOf(0)).then(cancelBugWithTheLastConsumer)
      .expect(not(partitionerFailureEndsTheHub(s, quiet)))
}
