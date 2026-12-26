// spec-kind: interface

// What users can rely on from a BroadcastHub: one producer, and consumers that all get its elements.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
// - Hub.scala is stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala.
// - HubSpec.scala is stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/HubSpec.scala.
// - stream-dynamic.md is docs/src/main/paradox/stream/stream-dynamic.md.
//
// What another model imports: the module `broadcast_hub_rules`, and nothing else.
//
//   import broadcast_hub_rules.* from "./broadcast_hub_contract"
//
// 1. Carry one more variable, `var s: Contract`, which starts as `start(..)` with the two settings.
// 2. Tell it what happens, with the functions under "What users do" and "What the hub does", in the
//    order in which the hub handles it. A step in which nothing of this happens keeps `s`. Pass the
//    elements and the places that your own hub gives out, never those that `s` expects. A consumer
//    joins when its registration enters the list of the hub. One step attaches all that one signal
//    attaches, because Pekko begins with the newest (Hub.scala:655-656 and 922). `heardAll` is yours to
//    derive: no word of a consumer is on its way to the hub. With `false` the place is checked less
//    closely.
// 3. Check `contractHolds(s, quiet)`. `quiet` says that your system has no step left, whatever users
//    have still to do. Write it from the conditions of your own steps.
//
// `broadcast_hub_contract` below uses the rules in this way.
//
// The hub is an actor in all but name. It handles one signal after the other (sequential processing),
// and every rule is about that order. To join and to leave are messages: nobody waits for the hub (fire
// and forget). A consumer that fails is removed and the others go on (let it crash). How elements
// travel from the hub to the consumers is not visible, and so not stated here.
//
// The promises. "Code" marks what Pekko's code does and no document says.
//
// - `everyElementInOrder`. From its first element on, a consumer gets every element once and in the
//   order of the producer: Hub.scala:455-459 and 940-963, HubSpec.scala:423-472 and 506-563.
// - `newcomersStartInPlace`. A consumer starts at the oldest element that the hub still keeps for the
//   others: Hub.scala:655-674 (code). With nobody attached it starts where the last one stopped:
//   Hub.scala:679-687, HubSpec.scala:500-504 and 708-749.
// - `newcomersAreAttached`. Consumers may join at any time: Hub.scala:458-459, stream-dynamic.md:129.
//   One that is cancelled before the hub has answered it counts together with the next one that joins:
//   Hub.scala:655-674 (code), HubSpec.scala:680-706.
// - `consumersSetThePace`. A consumer gets an element only when it asks for one, and then as soon as
//   there is one: Hub.scala:644-653, 854-861 and 940-985.
// - `slowestLimitsTheProducer`. The producer is asked while fewer than `bufferSize` elements wait for
//   the slowest consumer, or for the next one when nobody is attached: Hub.scala:483-485, 623-632 and
//   707-710, stream-dynamic.md:118-119 and 129-131, HubSpec.scala:537-550. The hub hears how far a
//   consumer is when that consumer has taken half a buffer, rounded up, and when it has to wait:
//   Hub.scala:557-558, 891 and 940-960 (code). `startAfterNrOfConsumers` holds the producer back until
//   that many consumers are attached, once: Hub.scala:504-506 and 671-674, HubSpec.scala:441-485.
// - `leaversAreRemoved`. A consumer that cancels, fails or has completed holds nobody back, and the
//   hub does not cancel its producer for it: Hub.scala:480-481, 676-688 and 965-973,
//   HubSpec.scala:474-498, 680-706 and 768-794.
// - `everybodyEnds`. When the producer completes, each consumer completes after its last element:
//   Hub.scala:478-479, 620-621 and 801-811, HubSpec.scala:423-563. When the producer fails, each
//   consumer fails, also one that has not asked, and what waits is skipped: Hub.scala:477-478 and
//   712-723, HubSpec.scala:590-618. A consumer that joins after the end sees the same end:
//   Hub.scala:479-480 and 917-927, HubSpec.scala:620-656. When the stream of the hub is stopped, every
//   consumer ends: Hub.scala:813-852, HubSpec.scala:658-678.
//
// Where Pekko's documents and its code disagree. fraktor follows the code. The first three were run on
// the published pekko-stream 2.0.0.
//
// - The document says that without consumers the hub "will not drop any elements":
//   stream-dynamic.md:129-131. The code drops them when the producer completes while nobody is
//   attached: the hub ends at once, and the next consumer only completes (Hub.scala:620-621, 801-811).
//   A buffer that is exactly full is the one exception. Then the hub stays until the next consumer has
//   come and gone.
// - The document says that "elements are buffered until this number of consumers have been connected":
//   Hub.scala:504. The code does not even ask the producer before that: Hub.scala:615-617, 628-632.
// - The document says that all consumers complete when the producer has: Hub.scala:478-479. While the
//   buffer is exactly full, the code has no place for the end mark: Hub.scala:620-621, 745-754. So a
//   consumer that has taken everything completes only after the slowest one has gone on.
// - The document says that a consumer that is cancelled "is simply removed": Hub.scala:480-481. A
//   consumer that another one's registration has attached, and that is cancelled before its own answer
//   arrives, stays attached: Hub.scala:929-938, 965-973. This is a race between two messages. It was
//   read in the code and not run. The rules allow both outcomes (`mayStay`).
//
// Where Pekko promises less than one might expect:
//
// - While the hub has not yet heard from its consumers, it still keeps older elements, and a newcomer
//   gets them as well. `attach` takes both cases.
// - After a stop of the hub's stream every consumer ends, but some complete and others fail. That
//   depends on where the producer runs: with the hub in one island consumers complete, behind an
//   asynchronous boundary they fail. `Stopped` stands for either.
//
// Changed on purpose: nothing a user can observe. The model leaves out
//
// - that each materialization of the Sink is a hub of its own (Hub.scala:474-475): this is one hub;
// - the checks of the two settings (Hub.scala:543-546).
//
// How far the checks go. Apalache covers every walk of three steps from `init`, which may start with
// a consumer in place, and only two steps in the quick run of CI. `quint run` samples walks of 20
// steps. The runs at the end play the longer scenarios and the broken versions.

// The contract as pure functions. This is the module to import.
module broadcast_hub_rules {
  type Signal = NotAsked | Asked | Cancelled

  // `Stopped` is an end by completion or by failure, because the stream of the hub was stopped.
  type End = Open | Completed | Failed | Stopped

  // The consumer `who` got `element` after `place` others. Consumers and elements are numbered from
  // zero, in the order in which they come to the hub.
  type Delivery = { who: int, place: int, element: int }

  // What can be seen from outside.
  type Observation = {
    producer: Signal,
    received: Set[Delivery],
    // Consumers whose stream has ended.
    completed: Set[int],
    failed: Set[int],
    stopped: Set[int],
  }

  type Contract = {
    observed: Observation,
    // `bufferSize` and `startAfterNrOfConsumers`.
    buffer: int,
    startAfter: int,
    // What users have done. `given` counts the elements, `wanted` those that each consumer asked for.
    given: int,
    producerEnd: End,
    joined: Set[int],
    left: Set[int],
    wanted: int -> int,
    // What the rules remember. Consumers that are attached to the hub, that it has removed, that know
    // that they are attached, and that may stay for ever because they left before they knew it.
    attached: Set[int],
    removed: Set[int],
    answered: Set[int],
    mayStay: Set[int],
    // Enough consumers were attached once.
    begun: bool,
    // The first element of each consumer, how many it has got, and how many of those the hub has not
    // heard of.
    from: int -> int,
    taken: int -> int,
    unheard: int -> int,
    // Consumers that were attached at a place where they must not start, or too late.
    misplaced: Set[int],
    // Where the last consumer stopped, and how the hub has ended for those that join now.
    resume: int,
    over: End,
  }

  // `names` are the consumers that may join.
  pure def start(names: Set[int], startAfter: int, buffer: int): Contract = {
    observed:
      { producer: NotAsked, received: Set(), completed: Set(), failed: Set(), stopped: Set() },
    buffer: buffer, startAfter: startAfter,
    given: 0, producerEnd: Open, joined: Set(), left: Set(), wanted: names.mapBy(_ => 0),
    attached: Set(), removed: Set(), answered: Set(), mayStay: Set(), begun: startAfter == 0,
    from: names.mapBy(_ => 0), taken: names.mapBy(_ => 0), unheard: names.mapBy(_ => 0),
    misplaced: Set(), resume: 0, over: Open,
  }

  pure def portion(c: Contract): int = (c.buffer + 1) / 2
  // The next element of a consumer, and the one that the hub believes to be its next.
  pure def position(c: Contract, who: int): int = c.from.get(who) + c.taken.get(who)
  pure def known(c: Contract, who: int): int = position(c, who) - c.unheard.get(who)
  // The oldest element that the hub keeps.
  pure def oldest(c: Contract): int =
    if (c.attached == Set()) c.resume
    else c.attached.fold(c.given, (low, k) => if (known(c, k) < low) known(c, k) else low)
  pure def isFull(c: Contract): bool = c.given - oldest(c) >= c.buffer

  pure def hasEnded(c: Contract, who: int): bool =
    who.in(c.observed.completed) or who.in(c.observed.failed) or who.in(c.observed.stopped)
  pure def isGone(c: Contract, who: int): bool = who.in(c.left) or hasEnded(c, who)
  pure def waits(c: Contract, who: int): bool = c.wanted.get(who) > c.taken.get(who)
  pure def wasAttached(c: Contract, who: int): bool = who.in(c.attached) or who.in(c.removed)

  // A consumer that has to wait tells the hub how far it is.
  pure def hear(c: Contract, who: int): Contract =
    if (wasAttached(c, who) and waits(c, who) and position(c, who) == c.given)
      { ...c, unheard: c.unheard.set(who, 0) }
    else c

  // What users do. A producer gives an element only when it is asked. The hub handles the end of its
  // stream after everything that the producer gave.
  pure def give(c: Contract): Contract =
    { ...c, given: c.given + 1, observed: { ...c.observed, producer: NotAsked } }

  pure def endProducer(c: Contract, end: End): Contract = {
    ...c, producerEnd: end, observed: { ...c.observed, producer: NotAsked },
    over: if (end == Completed and (c.attached != Set() or isFull(c))) c.over else end,
  }
  // Somebody stops the stream in which the producer feeds the hub.
  pure def stopHub(c: Contract): Contract = {
    ...c, over: Stopped, observed: { ...c.observed, producer: NotAsked },
    producerEnd: if (c.producerEnd == Open) Stopped else c.producerEnd,
  }

  // A consumer joins when its registration enters the list of the hub (Hub.scala:917-927). It leaves
  // when it cancels or fails, and wants nothing more.
  pure def join(c: Contract, who: int): Contract = { ...c, joined: c.joined.union(Set(who)) }
  pure def askFor(c: Contract, who: int, more: int): Contract =
    hear({ ...c, wanted: c.wanted.setBy(who, n => n + more) }, who)
  pure def leave(c: Contract, who: int): Contract = {
    ...c, left: c.left.union(Set(who)), wanted: c.wanted.set(who, c.taken.get(who)),
    mayStay:
      if (who.in(c.attached) and not(who.in(c.answered))) c.mayStay.union(Set(who)) else c.mayStay,
  }

  // What the hub does. `element` is the first one that the newcomer will get. `heardAll` says that the
  // hub has heard how far each consumer is.
  pure def attach(c: Contract, who: int, element: int, heardAll: bool): Contract = {
    val inPlace = and {
      c.over == Open, element <= oldest(c),
      if (c.attached == Set() or heardAll) element == oldest(c) else element >= c.given - c.buffer,
    }
    val attached = c.attached.union(Set(who))
    hear({
      ...c, attached: attached, from: c.from.set(who, element),
      begun: c.begun or attached.size() >= c.startAfter,
      misplaced: if (inPlace) c.misplaced else c.misplaced.union(Set(who)),
    }, who)
  }
  // The consumer knows that it is attached. It gets nothing before.
  pure def answer(c: Contract, who: int): Contract = { ...c, answered: c.answered.union(Set(who)) }

  pure def remove(c: Contract, who: int): Contract = {
    val left = c.attached.exclude(Set(who))
    {
      ...c, attached: left, removed: c.removed.union(Set(who)),
      resume: if (left == Set()) position(c, who) else c.resume,
      over: if (left == Set() and c.producerEnd == Completed) Completed else c.over,
    }
  }

  pure def ask(c: Contract): Contract = { ...c, observed: { ...c.observed, producer: Asked } }
  pure def cancel(c: Contract): Contract =
    { ...c, observed: { ...c.observed, producer: Cancelled } }

  pure def deliver(c: Contract, who: int, element: int): Contract = {
    val unheard = c.unheard.get(who) + 1
    hear({
      ...c, taken: c.taken.setBy(who, n => n + 1),
      unheard: c.unheard.set(who, if (unheard >= portion(c)) 0 else unheard),
      observed: {
        ...c.observed, received:
          c.observed.received.union(Set({ who: who, place: c.taken.get(who), element: element })),
      },
    }, who)
  }

  pure def conclude(c: Contract, who: int, end: End): Contract = {
    ...c, observed: {
      ...c.observed,
      completed: if (end == Completed) c.observed.completed.union(Set(who)) else c.observed.completed,
      failed: if (end == Failed) c.observed.failed.union(Set(who)) else c.observed.failed,
      stopped: if (end == Stopped) c.observed.stopped.union(Set(who)) else c.observed.stopped,
    },
  }

  // The promises.
  pure def everyElementInOrder(c: Contract): bool = c.observed.received.forall(d =>
    d.element == c.from.get(d.who) + d.place and d.element < c.given and d.who.in(c.answered))

  pure def newcomersStartInPlace(c: Contract): bool = c.misplaced == Set()

  // Whoever joined before one that is attached has been attached as well.
  pure def newcomersAreAttached(c: Contract, quiet: bool): bool = and {
    c.attached.forall(k => c.joined.forall(j => j < k implies wasAttached(c, j))),
    (quiet and c.over == Open) implies
      c.joined.forall(k => k.in(c.left) or (wasAttached(c, k) and k.in(c.answered))),
  }

  pure def consumersSetThePace(c: Contract, quiet: bool): bool = and {
    c.joined.forall(k => c.taken.get(k) <= c.wanted.get(k)),
    quiet implies c.attached.forall(k =>
      (not(isGone(c, k)) and waits(c, k)) implies position(c, k) == c.given),
  }

  pure def slowestLimitsTheProducer(c: Contract, quiet: bool): bool = {
    val mayAsk = c.begun and c.producerEnd == Open and not(isFull(c))
    and {
      c.observed.producer == Asked implies mayAsk,
      (quiet and mayAsk) implies c.observed.producer == Asked,
    }
  }

  pure def leaversAreRemoved(c: Contract, quiet: bool): bool = and {
    c.observed.producer != Cancelled,
    (quiet and c.over == Open) implies c.attached.forall(k => isGone(c, k) implies k.in(c.mayStay)),
  }

  // The last element of a consumer is out, and there is a place for the end mark.
  pure def mayComplete(c: Contract, who: int): bool = and {
    c.producerEnd == Completed, wasAttached(c, who), who.in(c.answered), waits(c, who),
    position(c, who) == c.given, not(isFull(c)),
  }

  pure def everybodyEnds(c: Contract, quiet: bool): bool = and {
    c.observed.completed.forall(k =>
      mayComplete(c, k) or (c.over == Completed and not(wasAttached(c, k)))),
    c.observed.failed != Set() implies c.over == Failed,
    c.observed.stopped != Set() implies c.over == Stopped,
    quiet implies c.joined.forall(k =>
      (c.over != Open or mayComplete(c, k)) implies isGone(c, k)),
  }

  pure def contractHolds(c: Contract, quiet: bool): bool = and {
    everyElementInOrder(c),
    newcomersStartInPlace(c),
    newcomersAreAttached(c, quiet),
    consumersSetThePace(c, quiet),
    slowestLimitsTheProducer(c, quiet),
    leaversAreRemoved(c, quiet),
    everybodyEnds(c, quiet),
  }
}

// The simplest system that keeps the contract: it hears at once how far each consumer is.
module broadcast_hub_contract {
  import broadcast_hub_rules.*

  pure val Consumers = Set(0, 1, 2)
  pure val MaxElements = 5
  pure val MaxWanted = 5

  var s: Contract
  // The element that each consumer gets next.
  var reading: int -> int
  // Consumers of which this system has lost track. Only a broken version loses one.
  var lost: Set[int]

  // A consumer that is attached from the start, so that a few steps lead to every kind of end.
  pure def withFirst(c: Contract, more: int): Contract =
    askFor(answer(attach(join(c, 0), 0, 0, true), 0), 0, more)

  action init = {
    nondet buffer = Set(1, 2, 4).oneOf()
    nondet startAfter = Set(0, 1, 2).oneOf()
    nondet more = Set(-1, 0, 2).oneOf()
    val fresh = start(Consumers, startAfter, buffer)
    val opened = if (more < 0) fresh else withFirst(fresh, more)
    all {
      s' = if (opened.begun) ask(opened) else opened,
      reading' = Consumers.mapBy(_ => 0),
      lost' = Set(),
    }
  }

  val pending = s.joined.filter(k => not(wasAttached(s, k)) and not(k.in(lost)))
  val canAttach = s.over == Open and pending.exists(k => not(k.in(s.left)))
  val canRemove = s.attached.filter(k => s.over == Open and isGone(s, k) and not(k.in(lost)))
  val canAsk = and {
    s.begun, s.producerEnd == Open, s.observed.producer == NotAsked, not(isFull(s)), lost == Set(),
  }
  val canDeliver = s.attached.filter(k => and {
    s.over == Open, not(isGone(s, k)), waits(s, k), reading.get(k) < s.given, not(k.in(lost)),
  })
  val canConclude = s.joined.filter(k =>
    not(isGone(s, k)) and not(k.in(lost)) and (s.over != Open or mayComplete(s, k)))
  val quiet = and {
    not(canAttach), canRemove == Set(), not(canAsk), canDeliver == Set(), canConclude == Set(),
  }

  action change(after: Contract): bool = all { s' = after, reading' = reading, lost' = lost }
  action changeAndLose(after: Contract, who: int): bool =
    all { s' = after, reading' = reading, lost' = lost.union(Set(who)) }

  // What the hub does by itself. All that wait to be attached start at the same element.
  action attachAt(who: Set[int], element: int): bool = all {
    s' = who.fold(s, (c, k) => answer(attach(c, k, element, true), k)),
    reading' = Consumers.mapBy(k => if (k.in(who)) element else reading.get(k)),
    lost' = lost,
  }
  action hubAttaches = all { canAttach, attachAt(pending, oldest(s)) }

  action removalOf(who: int): bool = all { who.in(canRemove), change(remove(s, who)) }
  action hubRemoves = { nondet who = canRemove.oneOf() removalOf(who) }

  action hubAsks = all { canAsk, change(ask(s)) }

  action handOver(who: int, element: int, following: int): bool = all {
    s' = deliver(s, who, element), reading' = reading.set(who, following), lost' = lost,
  }
  action deliveryTo(who: int): bool =
    all { who.in(canDeliver), handOver(who, reading.get(who), reading.get(who) + 1) }
  action hubDelivers = { nondet who = canDeliver.oneOf() deliveryTo(who) }

  action endOf(who: int): bool = all {
    who.in(canConclude), change(conclude(s, who, if (s.over == Open) Completed else s.over)),
  }
  action hubConcludes = { nondet who = canConclude.oneOf() endOf(who) }

  // What users do.
  action producerGives = all { s.observed.producer == Asked, s.given < MaxElements, change(give(s)) }
  action givesOne = all { s.observed.producer == Asked, change(give(s)) }
  action producerCompletes = all { s.producerEnd == Open, change(endProducer(s, Completed)) }
  action producerFails = all { s.producerEnd == Open, change(endProducer(s, Failed)) }
  action hubIsStopped = all { s.over == Open, change(stopHub(s)) }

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
    hubAttaches, hubRemoves, hubAsks, hubDelivers, hubConcludes,
    producerGives, consumerAsks, consumerJoins, any {
      consumerCancels, consumerFails, cancelledConsumerJoins,
      any { producerCompletes, producerFails, hubIsStopped },
    },
  }

  // Nobody acts. A replay looks here whether the hub has really no step left, also at the end of a walk.
  action nobodyActs = all { quiet, change(s) }

  // The part of `step` with one possible outcome: users act only when the hub has no step left. It
  // never ends, because nobody has to act.
  action settledStep = any {
    hubAttaches, hubRemoves, hubAsks, hubDelivers, hubConcludes,
    all {
      quiet,
      any {
        producerGives, consumerAsks, consumerJoins, any {
          consumerCancels, consumerFails, cancelledConsumerJoins,
          any { producerCompletes, producerFails, hubIsStopped, nobodyActs },
        },
      },
    },
  }

  val invariant = contractHolds(s, quiet)

  // Broken versions. None is part of `step`; each run below names what catches it.
  action deliverBugSkipsOne = {
    nondet who = canDeliver.oneOf()
    val element = reading.get(who) + 1
    all { element < s.given, handOver(who, element, element + 1) }
  }

  action deliverBugRepeats = {
    nondet who = canDeliver.filter(k => s.taken.get(k) > 0).oneOf()
    handOver(who, reading.get(who) - 1, reading.get(who))
  }

  action deliverBugUnasked = {
    nondet who = s.attached.filter(k =>
      not(isGone(s, k)) and not(waits(s, k)) and reading.get(k) < s.given).oneOf()
    handOver(who, reading.get(who), reading.get(who) + 1)
  }

  // The hub does not wake this consumer.
  action deliverBugForgetsConsumer = {
    nondet who = canDeliver.oneOf()
    changeAndLose(s, who)
  }

  action attachBugAtTheNewest = all { canAttach, attachAt(pending, s.given) }
  action attachBugAtTheFirst = all { canAttach, attachAt(pending, 0) }

  // The hub answers the newcomer only, and not the one that was cancelled before.
  action attachBugPassesOver = all { canAttach, attachAt(pending.exclude(s.left), oldest(s)) }

  action attachBugForgetsNewcomer = {
    nondet who = pending.oneOf()
    changeAndLose(s, who)
  }

  // What the document says: nothing that waits is dropped, although the producer has completed.
  action completeBugKeepsWhatWaits = all {
    s.over == Completed, s.given > s.resume, pending.exists(k => not(k.in(s.left))),
    attachAt(pending, s.resume),
  }

  // What the document says: a consumer that has everything completes, although the buffer is full.
  action completeBugWhileFull = {
    nondet who = s.attached.filter(k =>
      not(isGone(s, k)) and waits(s, k) and reading.get(k) == s.given).oneOf()
    all { s.producerEnd == Completed, isFull(s), change(conclude(s, who, Completed)) }
  }

  action completeBugDropsTheRest = {
    nondet who = canDeliver.oneOf()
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

  // What the document says: elements are buffered before enough consumers have come.
  action askBugBeforeTheStart = all {
    not(s.begun), s.producerEnd == Open, s.observed.producer == NotAsked, change(ask(s)),
  }

  action askBugIgnoresTheSlowest = all {
    s.begun, isFull(s), s.producerEnd == Open, s.observed.producer == NotAsked, change(ask(s)),
  }

  action askBugForgetsProducer = all { canAsk, changeAndLose(s, 0) }

  action leaveBugCancelsProducer = all {
    s.attached.size() == 1, canRemove != Set(), s.producerEnd == Open,
    change(cancel(s.attached.fold(s, (c, k) => remove(c, k)))),
  }

  action leaveBugKeepsPlace = {
    nondet who = canRemove.oneOf()
    changeAndLose(s, who)
  }

  pure def got(who: int, elements: List[int]): Set[Delivery] =
    elements.indices().map(i => { who: who, place: i, element: elements[i] })

  action opened(startAfter: int, buffer: int): bool = all {
    s' = start(Consumers, startAfter, buffer), reading' = Consumers.mapBy(_ => 0), lost' = Set(),
  }
  // The next consumer joins and is attached, with whoever waits for that as well.
  action connects = {
    val joinedNow = join(s, newcomer)
    val all_ = pending.union(Set(newcomer))
    all {
      s' = all_.fold(joinedNow, (c, k) => answer(attach(c, k, oldest(s), true), k)),
      reading' = Consumers.mapBy(k => if (k.in(all_)) oldest(s) else reading.get(k)),
      lost' = lost,
    }
  }

  // HubSpec.scala:423-472.
  run everyConsumerGetsEverythingTest =
    opened(1, 4).then(connects).then(hubAsks).then(givesOne)
      .then(connects).then(askOf(0, 2)).then(deliveryTo(0)).then(askOf(1, 2)).then(deliveryTo(1))
      .then(hubAsks).then(givesOne).then(deliveryTo(0)).then(deliveryTo(1))
      .expect(invariant and s.observed.received == got(0, List(0, 1)).union(got(1, List(0, 1))))

  // HubSpec.scala:441-485.
  run nothingBeforeTheStartTest =
    opened(2, 2).then(connects).then(askOf(0, 1)).expect(invariant and quiet and s.given == 0)
      .then(connects).then(hubAsks).then(givesOne).then(deliveryTo(0))
      .then(leaveOf(1)).then(removalOf(1)).then(hubAsks)
      .expect(invariant and quiet and s.observed.producer == Asked)

  // HubSpec.scala:474-485. A consumer that has left does not count.
  run leaverDoesNotCountForTheStartTest =
    opened(2, 2).then(connects).then(leaveOf(0)).then(removalOf(0)).then(connects)
      .expect(invariant and quiet and s.observed.producer == NotAsked)
      .then(connects).then(hubAsks).then(givesOne)
      .then(askOf(1, 1)).then(deliveryTo(1)).then(askOf(2, 1)).then(deliveryTo(2))
      .expect(invariant and s.observed.received == got(1, List(0)).union(got(2, List(0))))

  // HubSpec.scala:537-550.
  run slowestLimitsTheProducerTest =
    opened(0, 1).then(connects).then(connects).then(hubAsks).then(givesOne)
      .then(askOf(0, 2)).then(deliveryTo(0))
      .expect(invariant and quiet and s.observed.producer == NotAsked)
      .then(askOf(1, 1)).then(deliveryTo(1)).then(hubAsks).expect(invariant and quiet)

  // With a buffer of four the hub hears of two elements at a time, and of a consumer that waits.
  run hubHearsOfHalfABufferTest =
    opened(0, 4).then(connects).then(hubAsks).then(givesOne).then(hubAsks).then(givesOne)
      .then(hubAsks).then(givesOne).then(hubAsks).then(givesOne)
      .then(askOf(0, 1)).then(deliveryTo(0))
      .expect(invariant and quiet and s.observed.producer == NotAsked)
      .then(askOf(0, 1)).then(deliveryTo(0)).then(hubAsks).then(givesOne)
      .then(askOf(0, 1)).then(deliveryTo(0)).then(hubAsks).expect(invariant and quiet)

  // HubSpec.scala:500-504 and 708-749.
  run nextConsumerStartsWhereTheLastStoppedTest =
    opened(0, 2).then(connects).then(hubAsks).then(givesOne).then(hubAsks).then(givesOne)
      .then(askOf(0, 1)).then(deliveryTo(0)).then(leaveOf(0)).then(removalOf(0)).then(hubAsks)
      .expect(invariant and quiet)
      .then(connects).then(askOf(1, 1)).then(deliveryTo(1))
      .expect(invariant and quiet and got(1, List(1)).subseteq(s.observed.received))

  run newcomerStartsAtTheSlowestTest =
    opened(0, 2).then(connects).then(connects).then(hubAsks).then(givesOne).then(hubAsks).then(givesOne)
      .then(askOf(0, 2)).then(deliveryTo(0)).then(deliveryTo(0)).then(askOf(1, 1)).then(deliveryTo(1))
      .then(hubAsks).then(connects).then(askOf(2, 1)).then(deliveryTo(2))
      .expect(invariant and quiet and got(2, List(1)).subseteq(s.observed.received))

  // HubSpec.scala:680-706.
  run cancelledConsumerIsRemovedTest =
    opened(0, 1).then(hubAsks).then(cancelledConsumerJoins).expect(invariant and quiet)
      .then(consumerJoins).then(hubAttaches).then(removalOf(0)).then(askOf(1, 1)).then(givesOne)
      .then(deliveryTo(1)).then(hubAsks)
      .expect(invariant and quiet and s.attached == Set(1))

  // It still counts for `startAfterNrOfConsumers`.
  run cancelledConsumerCountsTest =
    opened(2, 1).then(cancelledConsumerJoins).then(consumerJoins).then(hubAttaches).then(removalOf(0))
      .then(hubAsks).expect(invariant and quiet and s.observed.producer == Asked)

  run everybodyCompletesTest =
    opened(0, 2).then(connects).then(connects).then(hubAsks).then(givesOne).then(hubAsks)
      .then(producerCompletes).then(askOf(0, 2)).then(deliveryTo(0)).then(endOf(0)).then(removalOf(0))
      .expect(invariant and quiet and s.over == Open)
      .then(connects).then(askOf(2, 2)).then(deliveryTo(2)).then(endOf(2)).then(removalOf(2))
      .then(askOf(1, 2)).then(deliveryTo(1)).then(endOf(1)).then(removalOf(1))
      .expect(invariant and quiet and s.over == Completed and s.observed.completed == Consumers)

  run fullBufferHoldsTheEndBackTest =
    opened(0, 1).then(connects).then(connects).then(hubAsks).then(givesOne)
      .then(producerCompletes).then(askOf(0, 2)).then(deliveryTo(0))
      .expect(invariant and quiet and s.observed.completed == Set())
      .then(askOf(1, 1)).then(deliveryTo(1)).then(endOf(0)).then(removalOf(0))
      .expect(invariant and quiet and s.observed.completed == Set(0))

  run elementsAreLostWithNobodyAttachedTest =
    opened(0, 2).then(hubAsks).then(givesOne).then(hubAsks).then(producerCompletes)
      .then(consumerJoins).then(endOf(0))
      .expect(invariant and quiet and s.observed.received == Set() and s.observed.completed == Set(0))

  run fullBufferIsKeptForTheNextTest =
    opened(0, 1).then(hubAsks).then(givesOne).then(producerCompletes)
      .expect(invariant and quiet and s.over == Open)
      .then(connects).then(askOf(0, 2)).then(deliveryTo(0)).then(endOf(0)).then(removalOf(0))
      .expect(invariant and quiet and s.observed.received == got(0, List(0)) and s.over == Completed)

  // HubSpec.scala:590-618 and 647-656.
  run failureReachesEverybodyTest =
    opened(0, 2).then(connects).then(hubAsks).then(givesOne).then(producerFails).then(endOf(0))
      .then(consumerJoins).then(endOf(1))
      .expect(invariant and quiet and s.observed.failed == Set(0, 1) and s.observed.received == Set())

  // HubSpec.scala:658-678.
  run stopReachesEverybodyTest =
    opened(0, 2).then(connects).then(hubAsks).then(hubIsStopped).then(endOf(0))
      .then(consumerJoins).then(endOf(1))
      .expect(invariant and quiet and s.observed.stopped == Set(0, 1))

  // The race that was only read: the consumer leaves after another one's registration attached it and
  // before its own answer. It may be removed or stay.
  run unansweredConsumerMayStayTest =
    opened(0, 1).then(hubAsks).then(consumerJoins).then(change(attach(s, 0, 0, true)))
      .then(leaveOf(0)).expect(s.mayStay == Set(0))
      .then(changeAndLose(s, 0)).then(givesOne)
      .expect(leaversAreRemoved(s, true) and slowestLimitsTheProducer(s, true))
      .then(change(remove(s, 0))).expect(leaversAreRemoved(s, true))

  // A consumer may be attached before it knows of the hub, or know of it before. Until both have
  // happened it gets neither elements nor the end.
  run nothingBeforeTheAnswerTest =
    opened(0, 2).then(hubAsks).then(givesOne).then(consumerJoins).then(change(attach(s, 0, 0, true)))
      .then(askOf(0, 2)).then(change(deliver(s, 0, 0))).expect(not(everyElementInOrder(s)))
      .then(producerCompletes).expect(not(mayComplete(s, 0)))
      .then(change(answer(s, 0))).expect(everyElementInOrder(s) and mayComplete(s, 0))
      .then(consumerJoins).then(change(answer(s, 1))).then(change({ ...s, given: 0 })).then(askOf(1, 1))
      .expect(not(mayComplete(s, 1)))
      .then(change(attach(s, 1, 0, true))).expect(mayComplete(s, 1))

  run deliverBugInventsOneTest =
    opened(0, 2).then(connects).then(askOf(0, 1)).then(change(deliver(s, 0, 0)))
      .expect(not(everyElementInOrder(s)))

  run deliverBugSkipsOneTest =
    opened(0, 2).then(connects).then(hubAsks).then(givesOne).then(hubAsks).then(givesOne)
      .then(askOf(0, 1)).then(deliverBugSkipsOne)
      .expect(not(everyElementInOrder(s)))

  run deliverBugRepeatsTest =
    opened(0, 2).then(connects).then(hubAsks).then(givesOne).then(hubAsks).then(givesOne)
      .then(askOf(0, 2)).then(deliveryTo(0)).then(deliverBugRepeats)
      .expect(not(everyElementInOrder(s)))

  run deliverBugUnaskedTest =
    opened(0, 1).then(connects).then(hubAsks).then(givesOne).then(deliverBugUnasked)
      .expect(everyElementInOrder(s) and not(consumersSetThePace(s, quiet)))

  run deliverBugForgetsConsumerTest =
    opened(0, 1).then(connects).then(hubAsks).then(askOf(0, 1)).then(givesOne)
      .then(deliverBugForgetsConsumer)
      .expect(quiet and not(consumersSetThePace(s, quiet)))

  run attachBugAtTheNewestTest =
    opened(0, 2).then(hubAsks).then(givesOne).then(consumerJoins).then(attachBugAtTheNewest)
      .expect(not(newcomersStartInPlace(s)))

  run attachBugAtTheFirstTest =
    opened(0, 1).then(connects).then(hubAsks).then(givesOne).then(askOf(0, 1)).then(deliveryTo(0))
      .then(leaveOf(0)).then(removalOf(0)).then(consumerJoins).then(attachBugAtTheFirst)
      .expect(not(newcomersStartInPlace(s)))

  run attachBugPassesOverTest =
    opened(2, 1).then(cancelledConsumerJoins).then(consumerJoins).then(attachBugPassesOver)
      .expect(not(newcomersAreAttached(s, quiet)))

  run attachBugForgetsNewcomerTest =
    opened(0, 1).then(hubAsks).then(consumerJoins).then(attachBugForgetsNewcomer)
      .expect(quiet and not(newcomersAreAttached(s, quiet)))

  run completeBugKeepsWhatWaitsTest =
    opened(0, 2).then(hubAsks).then(givesOne).then(producerCompletes).then(consumerJoins)
      .then(completeBugKeepsWhatWaits)
      .expect(not(newcomersStartInPlace(s)))

  run completeBugWhileFullTest =
    opened(0, 1).then(connects).then(connects).then(hubAsks).then(givesOne).then(producerCompletes)
      .then(askOf(0, 2)).then(deliveryTo(0)).then(completeBugWhileFull)
      .expect(not(everybodyEnds(s, quiet)))

  run completeBugDropsTheRestTest =
    opened(0, 2).then(connects).then(hubAsks).then(givesOne).then(producerCompletes)
      .then(askOf(0, 1)).then(completeBugDropsTheRest)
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

  run askBugBeforeTheStartTest =
    opened(1, 1).then(askBugBeforeTheStart)
      .expect(not(slowestLimitsTheProducer(s, quiet)))

  run askBugIgnoresTheSlowestTest =
    opened(0, 1).then(connects).then(hubAsks).then(givesOne).then(askBugIgnoresTheSlowest)
      .expect(not(slowestLimitsTheProducer(s, quiet)))

  run askBugForgetsProducerTest =
    opened(0, 1).then(askBugForgetsProducer)
      .expect(quiet and not(slowestLimitsTheProducer(s, quiet)))

  run leaveBugCancelsProducerTest =
    opened(0, 1).then(connects).then(leaveOf(0)).then(leaveBugCancelsProducer)
      .expect(not(leaversAreRemoved(s, quiet)))

  run leaveBugKeepsPlaceTest =
    opened(0, 1).then(connects).then(leaveOf(0)).then(leaveBugKeepsPlace)
      .expect(quiet and not(leaversAreRemoved(s, quiet)))
}
