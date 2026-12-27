// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl

// How a PartitionHub works inside: the messages between the stage of the hub and the stages of its
// consumers. The contract in partition_hub_contract.qnt says what users can rely on. This model feeds
// that contract with what its stages do, and checks that every order of the messages keeps it.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f),
// Hub.scala is stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala.
//
// - The hub starts, gives its callback to the consumers that wait for it, and asks its producer
//   unless it has to wait for consumers: 1332-1337, 1511-1515. `hubStarts`.
// - A consumer puts itself into the registrations or learns how the hub has ended: 1521-1531.
//   `consumerJoins`.
// - The hub handles one event after the other: 1388-1431. `hubHandles`, with one branch for each event.
// - An element goes to the consumer that the partitioner names, or waits for the first one: 1339-1368.
//   `producerGives`, `publish`, `route`, `offer`. `tryPull`: 1383-1386.
// - The end or the failure comes from the producer: 1370-1381, 1433-1444. `producerCompletes`,
//   `producerFails`.
// - The stage of the hub stops, by itself or by its materializer: 1446-1477. `stopHubStage`, `hubIsStopped`.
// - A consumer handles one command after the other: 1511-1515, 1557-1567. `consumerHandles`.
// - A consumer reads for its downstream: 1479-1487, 1537-1550. `serveOnce`.
// - A consumer stops and unregisters itself if it knows the hub: 1552-1555. `stopReader`.
//
// Changed on purpose, without a difference that anybody could see:
//
// - The producer says with each element whom the partitioner will choose for it. So the runs need no
//   partitioner of their own, and an element that waits keeps its answer.
// - A consumer reads all that it can in one step. A longer walk with smaller requests has the orders in
//   which something happens in between.
// - The hub hands its callback out in one step, where Pekko goes through an execution context.
// - A consumer takes its element first and then compares the size that all queues had before. Pekko
//   compares first (1479-1487), and a hub that handles `TryPull` in between finds no room yet.
//
// What was checked. `quint run` has sampled a million walks of up to 40 steps without a violation. CI plays the
// runs and the broken versions here and on the Rust code. Its `quint verify` takes one step from every
// start state only, because the second one needs more time than CI has.
//
// Rust-specific transitions that Pekko has no counterpart for: none. A message to a stage that has
// stopped is dropped, and what waited in its mailbox goes with it, as in Pekko. `AsyncCallback` does
// both; async_callback_lifecycle.qnt describes it.
//
// `fault` names a broken version. `init` has none. Each run whose name starts with `bug` plays one and
// says which promise it breaks.

// What the models of the hubs share. broadcast_hub_internals_impl.qnt imports it too.
module stream_hub_impl_types {
  // The last step, so that a replay can repeat it. `init` has a variant of its own, because Apalache
  // cannot type a sum type of one variant.
  type LastAction =
      Began({ name: str, who: int, count: int })
    | Taken({ name: str, who: int, count: int })
}

// The messages and the state of the model. They are a module of their own because of the order in which
// Quint 0.35.0 flattens modules: by the depth of their imports. The module that names the rules `contract`
// has to come after `partition_hub_contract`, which imports the same rules without a name. At the same
// depth it can come first, and `quint compile` and `quint verify` then fail with QNT404.
module partition_hub_impl_defs {
  import stream_hub_types.* from "../interface/partition_hub_contract"
  import partition_hub_rules.* from "../interface/partition_hub_contract"

  pure val Names = Set(0, 1, 2)
  pure val InOrder = [0, 1, 2]
  pure val MaxElements = 4
  pure val MaxWanted = 4

  // Other answers of the partitioner than a consumer.
  pure val Drops = -1
  pure val Fails = -2

  // What the producer leaves in a queue when it completes.
  pure val EndMark = -1

  type HubEvent = RegistrationPending | Unregister(int) | NeedWakeup(int) | TryPull

  type ConsumerEvent = HubReady | Wakeup | HubCompleted(End) | Initialize

  type Hub = {
    started: bool,
    initialized: bool,
    // `Open` while the producer can still give something.
    upstream: End,
    // `Open` while the stage runs.
    ended: End,
    // The latest one first.
    registrations: List[int],
    active: Set[int],
    // The elements that wait for each consumer, and those that wait for the partitioner.
    queues: int -> List[int],
    pending: List[int],
    // Consumers that wait for a wakeup.
    asleep: Set[int],
    inbox: List[HubEvent],
  }

  type Reader = {
    live: bool,
    knowsHub: bool,
    inbox: List[ConsumerEvent],
    // What its downstream has seen.
    got: List[int],
    sawEnd: str,
  }

  type System = {
    s: Contract, hub: Hub, readers: int -> Reader,
    // Whom the partitioner chooses for each element.
    choices: List[int],
    fault: str,
  }

  // What the replay compares after each step. `call` is the last element that the partitioner has seen,
  // and `ids` and `sizes` what it was shown with it.
  type Compared = {
    asked: bool, cancelled: bool, call: int, ids: List[int], sizes: List[int],
    forHub: int, for0: int, for1: int, for2: int,
    got0: List[int], got1: List[int], got2: List[int], end0: str, end1: str, end2: str,
  }
}

module partition_hub_impl {
  import stream_hub_types.* from "../interface/partition_hub_contract"
  import partition_hub_rules as contract from "../interface/partition_hub_contract"
  import partition_hub_impl_defs.*
  import stream_hub_impl_types.*

  var lastAction: LastAction
  var system: System
  var seen: contract::Contract
  var shown: Compared

  val s: contract::Contract = system.s

  pure def sizeShown(c: contract::Contract, who: int): int =
    c.observed.call.consumers.fold(0, (n, k) => if (k.id == who) k.queueSize else n)

  pure def show(y: System): Compared = {
    pure val waiting = Names.mapBy(k => length(y.readers.get(k).inbox))
    pure val ids = InOrder.select(k => y.s.observed.call.consumers.exists(c => c.id == k))
    {
      asked: y.s.observed.producer == Asked, cancelled: y.s.observed.producer == Cancelled,
      call: y.s.observed.call.element, ids: ids,
      sizes: ids.foldl([], (l, k) => l.append(sizeShown(y.s, k))),
      forHub: length(y.hub.inbox),
      for0: waiting.get(0), for1: waiting.get(1), for2: waiting.get(2),
      got0: y.readers.get(0).got, got1: y.readers.get(1).got, got2: y.readers.get(2).got,
      end0: y.readers.get(0).sawEnd, end1: y.readers.get(1).sawEnd, end2: y.readers.get(2).sawEnd,
    }
  }

  pure def isBroken(y: System, fault: str): bool = y.fault == fault

  // Messages. A stopped stage takes none.
  pure def tellHub(y: System, event: HubEvent): System =
    if (y.hub.ended != Open) y
    else { ...y, hub: { ...y.hub, inbox: y.hub.inbox.append(event) } }

  pure def tellReader(y: System, who: int, event: ConsumerEvent): System = {
    pure val reader = y.readers.get(who)
    if (not(reader.live)) y
    else { ...y, readers: y.readers.set(who, { ...reader, inbox: reader.inbox.append(event) }) }
  }

  // The consumer `who` stops. One that does not know the hub cannot tell it.
  pure def stopReader(y: System, who: int): System = {
    pure val reader = y.readers.get(who)
    pure val stopped =
      { ...y, readers: y.readers.set(who, { ...reader, live: false, inbox: [] }) }
    if (reader.knowsHub) tellHub(stopped, Unregister(who)) else stopped
  }

  // Its downstream sees `end`. Nobody can tell a stop from a completion there.
  pure def concludeReader(y: System, who: int, end: End): System = {
    pure val reader = y.readers.get(who)
    pure val seen = if (end == Failed) "failed" else "completed"
    { ...y, s: contract::conclude(y.s, who, end), readers: y.readers.set(who, { ...reader, sawEnd: seen }) }
  }

  // What waits in all queues together, with the end marks.
  pure def total(y: System): int = Names.fold(0, (n, k) => n + length(y.hub.queues.get(k)))

  type Served = { y: System, more: bool, ends: bool }

  // One `onPull`. `more` says that downstream pulls again, `ends` that the consumer has completed.
  pure def serveOnce(y: System, who: int): Served = {
    pure val reader = y.readers.get(who)
    pure val queue = y.hub.queues.get(who)
    if (not(reader.live and reader.knowsHub and contract::waits(y.s, who))) { y: y, more: false, ends: false }
    else {
      pure val atHalf = total(y) == (y.s.buffer + 1) / 2
      pure val told = if (atHalf or isBroken(y, "reportsEveryRead")) tellHub(y, TryPull) else y
      if (queue == []) { y: tellHub(told, NeedWakeup(who)), more: false, ends: false }
      else {
        pure val taken = { ...told, hub: { ...told.hub, queues: told.hub.queues.set(who, queue.tail()) } }
        if (queue.head() == EndMark)
          { y: concludeReader(taken, who, Completed), more: false, ends: true }
        else {
          pure val after = { ...reader, got: reader.got.append(queue.head()) }
          {
            y: { ...taken, s: contract::deliver(y.s, who, queue.head()), readers: y.readers.set(who, after) },
            more: true, ends: false,
          }
        }
      }
    }
  }

  // `onPull` again and again, until the consumer has to wait or its downstream has enough.
  pure def serve(y: System, who: int): System = {
    pure val last = range(0, MaxWanted + 1).foldl({ y: y, more: true, ends: false }, (acc, _) =>
      if (acc.more) serveOnce(acc.y, who) else acc)
    if (last.ends) stopReader(last.y, who) else last.y
  }

  // Whatever the event tells, the consumer then reads for the demand that waits.
  pure def consumerTakes(y: System, who: int, event: ConsumerEvent): System = match event {
    | HubReady => {
      pure val knowing =
        { ...y, s: contract::answer(y.s, who), readers: y.readers.setBy(who, r => { ...r, knowsHub: true }) }
      serve(tellHub(knowing, RegistrationPending), who)
    }
    | HubCompleted(end) => stopReader(concludeReader(y, who, end), who)
    | _ => serve(y, who)
  }

  // The hub.
  pure def hubIsFull(y: System): bool =
    total(y) + length(y.hub.pending) >= y.s.buffer and not(isBroken(y, "ignoresTheBuffer"))

  pure def tryPull(y: System): System =
    if (and {
      y.hub.ended == Open, y.hub.initialized, y.hub.upstream == Open,
      y.s.observed.producer == NotAsked, not(hubIsFull(y)),
    }) { ...y, s: contract::ask(y.s) }
    else y

  // `postStop`: whoever waits to be attached and whoever is attached hears of the end.
  pure def stopHubStage(y: System, end: End): System = {
    pure val stopped = { ...y, hub: { ...y.hub, ended: end, registrations: [], inbox: [] } }
    pure val told =
      if (isBroken(y, "forgetsThePending")) stopped
      else y.hub.registrations.foldl(stopped, (acc, k) => tellReader(acc, k, HubCompleted(end)))
    y.hub.active.fold(told, (acc, k) => tellReader(acc, k, HubCompleted(end)))
  }

  // Puts an element or the end mark into a queue, and wakes its consumer if that waits.
  pure def offer(y: System, who: int, what: int): System = {
    pure val filled = {
      ...y, hub: {
        ...y.hub, queues: y.hub.queues.setBy(who, q => q.append(what)),
        asleep: y.hub.asleep.exclude(Set(who)),
      },
    }
    if (who.in(y.hub.asleep)) tellReader(filled, who, Wakeup) else filled
  }

  // The partitioner chooses, or the hub fails with it and cancels the producer.
  pure def route(y: System, element: int): System = {
    pure val chosen = y.choices[element]
    pure val hidesSizes = isBroken(y, "hidesTheQueueSizes")
    pure val called = contract::callPartitioner(y.s, {
      element: element, ascending: true,
      consumers: y.hub.active.map(k =>
        { id: k, queueSize: if (hidesSizes) 0 else length(y.hub.queues.get(k)) }),
    })
    if (chosen == Drops) { ...y, s: contract::choose(called, chosen) }
    else if (chosen.in(y.hub.active)) offer({ ...y, s: contract::choose(called, chosen) }, chosen, element)
    else if (chosen != Fails and isBroken(y, "ignoresAStranger")) { ...y, s: contract::choose(called, chosen) }
    else {
      pure val failed = if (chosen == Fails) contract::failPartitioner(called) else contract::choose(called, chosen)
      stopHubStage({ ...y, s: contract::cancel(failed), hub: { ...y.hub, upstream: Completed } }, Completed)
    }
  }

  // The partitioner has nobody to choose before the hub has started and while nobody is attached.
  pure def canRoute(y: System): bool = y.hub.initialized and y.hub.active != Set()
  pure def publish(y: System, element: int): System =
    if (canRoute(y)) route(y, element)
    else { ...y, hub: { ...y.hub, pending: y.hub.pending.append(element) } }

  pure def attachAll(y: System): System = {
    pure val taken = { ...y, hub: { ...y.hub, registrations: [] } }
    y.hub.registrations.foldl(taken, (acc, k) =>
      if (isBroken(y, "passesOverTheCancelled") and not(y.readers.get(k).live)) acc
      else {
        // #2474.
        pure val queue =
          if (isBroken(y, "completesTheNewcomer") and y.hub.upstream != Open) [EndMark] else []
        pure val hub =
          { ...acc.hub, active: acc.hub.active.union(Set(k)), queues: acc.hub.queues.set(k, queue) }
        tellReader({ ...acc, s: contract::attach(acc.s, k), hub: hub }, k, Initialize)
      })
  }

  pure def hubTakes(y: System, event: HubEvent): System = match event {
    | RegistrationPending => {
      pure val attached = attachAll(y)
      pure val begins = size(attached.hub.active) >= y.s.startAfter
      pure val ready =
        { ...attached, hub: { ...attached.hub, initialized: y.hub.initialized or begins } }
      pure val released =
        if (not(canRoute(ready)) or isBroken(y, "keepsThePending")) ready
        else ready.hub.pending.foldl({ ...ready, hub: { ...ready.hub, pending: [] } }, (acc, e) =>
          if (acc.hub.ended == Open) route(acc, e) else acc)
      tryPull(released)
    }
    | NeedWakeup(who) =>
      if (y.hub.queues.get(who) != [] and not(isBroken(y, "losesTheWakeup"))) tellReader(y, who, Wakeup)
      else tryPull({ ...y, hub: { ...y.hub, asleep: y.hub.asleep.union(Set(who)) } })
    | TryPull => tryPull(y)
    | Unregister(who) => {
      pure val left = y.hub.active.exclude(Set(who))
      pure val removed = {
        ...y, s: contract::remove(y.s, who),
        hub: {
          ...y.hub, active: left, asleep: y.hub.asleep.exclude(Set(who)),
          queues: if (isBroken(y, "keepsThePlace")) y.hub.queues else y.hub.queues.set(who, []),
        },
      }
      if (left != Set() or isBroken(y, "asksWithoutConsumers")) tryPull(removed)
      else if (y.hub.upstream != Open and not(isBroken(y, "staysOpenAlone")))
        stopHubStage(removed, Completed)
      else removed
    }
  }

  // The steps.
  action opened(fault: str, startAfter: int, buffer: int): bool = {
    pure val y: System = {
      s: contract::start(Names, startAfter, buffer),
      hub: {
        started: false, initialized: false, upstream: Open, ended: Open, registrations: [],
        active: Set(), queues: Names.mapBy(_ => []), pending: [], asleep: Set(), inbox: [],
      },
      readers: Names.mapBy(_ => { live: false, knowsHub: false, inbox: [], got: [], sawEnd: "" }),
      choices: [],
      fault: fault,
    }
    all {
      system' = y, seen' = y.s, shown' = show(y),
      lastAction' = Began({ name: "opened", who: startAfter, count: buffer }),
    }
  }

  action init = {
    nondet buffer = Set(1, 2, 3).oneOf()
    nondet startAfter = Set(0, 1, 2).oneOf()
    opened("", startAfter, buffer)
  }

  action become(name: str, who: int, count: int, y: System): bool = all {
    system' = y, seen' = y.s, shown' = show(y), lastAction' = Taken({ name: name, who: who, count: count }),
  }

  action hubStarts = all {
    not(system.hub.started), system.hub.ended == Open,
    {
      val started = { ...system, hub: { ...system.hub, started: true } }
      val told = Names.fold(started, (acc, k) => tellReader(acc, k, HubReady))
      val pulls = s.startAfter == 0 or isBroken(system, "startsAtOnce")
      become("hubStarts", 0, 0, if (pulls) { ...told, s: contract::ask(told.s) } else told)
    },
  }

  action hubHandles = all {
    system.hub.inbox != [],
    become("hubHandles", 0, 0,
      hubTakes({ ...system, hub: { ...system.hub, inbox: system.hub.inbox.tail() } },
        system.hub.inbox.head())),
  }

  action handlesOne(who: int): bool = {
    val reader = system.readers.get(who)
    all {
      reader.inbox != [],
      become("consumerHandles", who, 0,
        consumerTakes({
          ...system, readers: system.readers.set(who, { ...reader, inbox: reader.inbox.tail() }),
        }, who, reader.inbox.head())),
    }
  }
  action consumerHandles = {
    nondet who = Names.filter(k => system.readers.get(k).inbox != []).oneOf()
    handlesOne(who)
  }

  // The producer gives the next element, for which the partitioner will choose `who`.
  action givesFor(who: int): bool = all {
    s.observed.producer == Asked, s.given < MaxElements,
    {
      val given = { ...system, s: contract::give(s), choices: system.choices.append(who) }
      val published = publish(given, s.given)
      val pulls = published.hub.ended == Open and not(hubIsFull(published))
      become("producerGives", who, s.given,
        if (pulls) { ...published, s: contract::ask(published.s) } else published)
    },
  }
  action producerGives = {
    nondet who = Names.union(Set(Drops, Fails)).oneOf()
    givesFor(who)
  }

  val producerRuns = system.hub.started and system.hub.ended == Open and system.hub.upstream == Open

  action producerCompletes = all {
    producerRuns,
    {
      val over =
        { ...system, s: contract::endProducer(s, Completed), hub: { ...system.hub, upstream: Completed } }
      become("producerCompletes", 0, 0,
        if (system.hub.active != Set())
          system.hub.active.fold(over, (acc, k) => offer(acc, k, EndMark))
        else if (isBroken(system, "staysOpenAlone")) over
        else stopHubStage(over, Completed))
    },
  }

  action producerFails = all {
    producerRuns,
    become("producerFails", 0, 0, stopHubStage(
      { ...system, s: contract::endProducer(s, Failed), hub: { ...system.hub, upstream: Failed } }, Failed)),
  }

  action hubIsStopped = all {
    system.hub.started, system.hub.ended == Open,
    become("hubIsStopped", 0, 0, stopHubStage({ ...system, s: contract::stopHub(s) }, Stopped)),
  }

  action consumerJoins = {
    val who = s.joined.size()
    val joined = { ...system, s: contract::join(s, who) }
    val reader = system.readers.get(who)
    val registered = {
      ...joined,
      hub: { ...system.hub, registrations: [who].concat(system.hub.registrations) },
      readers: system.readers.set(who, { ...reader, live: true }),
    }
    all {
      who < Names.size(),
      become("consumerJoins", who, 0,
        if (system.hub.ended != Open) concludeReader(joined, who, system.hub.ended)
        else if (system.hub.started) tellReader(registered, who, HubReady)
        else registered),
    }
  }

  action asksFor(who: int, count: int): bool = all {
    system.readers.get(who).live, s.wanted.get(who) + count <= MaxWanted,
    {
      // Downstream pulls only once, however much it asks for.
      val asked = { ...system, s: contract::askFor(s, who, count) }
      become("asksFor", who, count, if (contract::waits(s, who)) asked else serve(asked, who))
    },
  }
  val present = Names.filter(k => system.readers.get(k).live)
  action consumerAsks = {
    nondet who = present.oneOf()
    nondet count = Set(1, 2).oneOf()
    asksFor(who, count)
  }

  action leaves(who: int): bool = all {
    system.readers.get(who).live,
    become("leaves", who, 0, stopReader({ ...system, s: contract::leave(s, who) }, who)),
  }
  action consumerLeaves = { nondet who = present.oneOf() leaves(who) }

  action step = any {
    hubStarts, hubHandles, consumerHandles, producerGives, consumerAsks, consumerJoins,
    any { consumerLeaves, any { producerCompletes, producerFails, hubIsStopped } },
  }

  // No message is on its way.
  val quiet = and {
    system.hub.started, system.hub.inbox == [], Names.forall(k => system.readers.get(k).inbox == []),
  }

  // The hub holds on to nobody that Pekko lets go (#2559). An ended hub has no registrations. A hub with
  // nothing on its way has attached the consumers that run. Only consumers that stopped before they knew
  // the hub are left (1552-1555), registered or attached.
  val keepsNoLeaver = and {
    system.hub.ended != Open implies system.hub.registrations == [],
    (quiet and system.hub.ended == Open) implies and {
      system.hub.registrations.select(k => system.readers.get(k).live) == [],
      system.hub.active.forall(k => system.readers.get(k).live or not(system.readers.get(k).knowsHub)),
    },
  }

  val staysInTheBuffer = {
    val marks = Names.fold(0, (n, k) => n + length(system.hub.queues.get(k).select(e => e == EndMark)))
    total(system) - marks + length(system.hub.pending) <= s.buffer
  }

  // Everything that partition_hub_contract.qnt promises.
  invariant contractKept = contract::contractHolds(seen, quiet)
  val keepsTheContract = contractKept

  val invariant = and { keepsTheContract, keepsNoLeaver, staysInTheBuffer }

  // One consumer from its registration until it can read.
  action attaches(who: int): bool =
    consumerJoins.then(handlesOne(who)).then(hubHandles).then(handlesOne(who))

  action started(fault: str, startAfter: int, buffer: int): bool =
    opened(fault, startAfter, buffer).then(hubStarts)

  // HubSpec.scala:865-898.
  run elementsGoToTheChosenTest =
    started("", 2, 3).then(attaches(0)).then(attaches(1))
      .then(asksFor(0, 2)).then(asksFor(1, 1)).then(hubHandles).then(hubHandles)
      .then(givesFor(0)).then(givesFor(1)).then(handlesOne(1)).then(handlesOne(0))
      .expect(shown.got0 == [0] and shown.got1 == [1]).then(hubHandles).then(hubHandles)
      .then(givesFor(Drops)).then(givesFor(0)).then(handlesOne(0))
      .expect(invariant and shown.got0 == [0, 3] and shown.got1 == [1])

  // A consumer that ran before the hub did, HubSpec.scala:805-814.
  run startsAfterTwoConsumersTest =
    opened("", 2, 2).then(consumerJoins).then(asksFor(0, 1)).then(hubStarts)
      .then(handlesOne(0)).then(hubHandles).then(hubHandles).then(handlesOne(0)).then(hubHandles)
      .expect(invariant and quiet and not(shown.asked))
      .then(attaches(1)).expect(shown.asked)
      .then(givesFor(0)).then(handlesOne(0)).expect(invariant and shown.got0 == [0])

  // The first consumer gets what came before it. The partitioner sees it before the consumer reads.
  action waitsForTheFirst(fault: str): bool =
    started(fault, 0, 3).then(givesFor(0)).then(givesFor(0)).then(attaches(0))

  run elementsWaitForTheFirstConsumerTest =
    waitsForTheFirst("").expect(shown.call == 1 and shown.sizes == [1])
      .then(asksFor(0, 2)).then(hubHandles).expect(invariant and quiet and shown.got0 == [0, 1])

  action showsTheSizes(fault: str): bool =
    started(fault, 0, 3).then(attaches(0)).then(attaches(1))
      .then(givesFor(0)).then(givesFor(0)).then(givesFor(1))

  // #2557, HubSpec.scala:853-863.
  run partitionerSeesTheQueueSizesTest =
    showsTheSizes("").expect(invariant and quiet and shown.ids == [0, 1] and shown.sizes == [2, 0])

  // An element comes while the news that the consumer waits is on its way.
  action fallsAsleepTooLate(fault: str): bool =
    started(fault, 0, 2).then(attaches(0)).then(asksFor(0, 1)).then(givesFor(0)).then(hubHandles)

  run wakeupIsNotLostTest =
    fallsAsleepTooLate("").expect(shown.for0 == 1).then(handlesOne(0)).then(hubHandles)
      .expect(invariant and quiet and shown.got0 == [0])

  action fills(fault: str): bool =
    started(fault, 0, 3).then(attaches(0)).then(givesFor(0)).then(givesFor(0)).then(givesFor(0))

  // #2556, HubSpec.scala:996-1000. The hub hears of half a buffer.
  run hubHearsOfHalfABufferTest =
    fills("").expect(not(shown.asked)).then(asksFor(0, 1)).expect(shown.forHub == 0 and invariant and quiet)
      .then(asksFor(0, 1)).expect(shown.forHub == 1).then(hubHandles)
      .expect(invariant and quiet and shown.asked)

  action othersGoOn(fault: str): bool =
    started(fault, 0, 1).then(attaches(0)).then(attaches(1)).then(givesFor(0)).then(leaves(0))
      .then(hubHandles)

  // What waited for the leaver is gone, and its place is free.
  run othersGoOnWithoutTheLeaverTest =
    othersGoOn("").expect(invariant and quiet and shown.asked).then(givesFor(1)).then(asksFor(1, 1))
      .then(hubHandles).expect(invariant and quiet and shown.got1 == [1] and shown.ids == [1])

  action lastOneLeavesAFullBuffer(fault: str): bool =
    started(fault, 0, 1).then(attaches(0)).then(givesFor(0)).then(leaves(0)).then(hubHandles)

  // 1422-1429: nobody looks for room after the last consumer.
  run hubWaitsForTheNextConsumerTest =
    lastOneLeavesAFullBuffer("").expect(invariant and quiet and not(shown.asked))
      .then(attaches(1)).expect(invariant and quiet and shown.asked)

  action joinsAfterACancelledOne(fault: str): bool =
    started(fault, 0, 1).then(consumerJoins).then(leaves(0)).then(attaches(1)).then(givesFor(0))

  // 1403-1409 and 1552-1555: a consumer that is cancelled before the hub has answered stays.
  run cancelledConsumerStaysTest =
    joinsAfterACancelledOne("").then(asksFor(1, 1)).then(hubHandles).then(hubHandles)
      .expect(invariant and quiet and shown.ids == [0, 1] and not(shown.asked))

  // HubSpec.scala:1014-1041.
  run completesWithoutConsumersTest =
    started("", 0, 2).then(givesFor(0)).then(producerCompletes).expect(system.hub.ended == Completed)
      .then(consumerJoins).expect(invariant and quiet and shown.end0 == "completed")

  run completesAfterTheLastConsumerTest =
    started("", 0, 2).then(attaches(0)).then(givesFor(0)).then(producerCompletes).then(asksFor(0, 2))
      .then(hubHandles).then(hubHandles).expect(system.hub.ended == Completed)
      .then(consumerJoins).expect(invariant and quiet and shown.got0 == [0])
      .expect(shown.end0 == "completed" and shown.end1 == "completed")

  action joinsDuringTheDrain(fault: str): bool =
    started(fault, 0, 1).then(attaches(0)).then(givesFor(0)).then(producerCompletes)
      .then(attaches(1)).then(asksFor(1, 1))

  // #2474, 1370-1381 and 1403-1409: a newcomer that finds the hub open neither reads nor completes.
  run newcomerDuringTheDrainWaitsTest =
    joinsDuringTheDrain("").then(hubHandles).then(asksFor(0, 2)).then(hubHandles).then(hubHandles)
      .expect(invariant and quiet and shown.end0 == "completed" and shown.end1 == "")

  // HubSpec.scala:975-1012 and 1043-1053. The failure overtakes the element that waits.
  run failureReachesEverybodyTest =
    started("", 0, 2).then(attaches(0)).then(givesFor(0)).then(consumerJoins).then(producerFails)
      .then(handlesOne(0)).then(handlesOne(1)).then(handlesOne(1))
      .then(consumerJoins).expect(invariant and quiet and shown.got0 == [])
      .expect(shown.end0 == "failed" and shown.end1 == "failed" and shown.end2 == "failed")

  // HubSpec.scala:1067-1088.
  run stopReachesEverybodyTest =
    started("", 0, 2).then(attaches(0)).then(consumerJoins).then(hubIsStopped)
      .then(handlesOne(0)).then(handlesOne(1)).then(handlesOne(1)).then(consumerJoins)
      .expect(invariant and quiet and shown.end0 == "completed")
      .expect(shown.end1 == "completed" and shown.end2 == "completed")

  action namesAStranger(fault: str): bool = started(fault, 0, 2).then(attaches(0)).then(givesFor(1))

  // 1222-1224: the queue of a consumer that is not attached does not exist.
  run strangerEndsTheHubTest =
    namesAStranger("").expect(shown.cancelled).then(handlesOne(0)).then(consumerJoins)
      .expect(invariant and quiet and shown.end0 == "completed" and shown.end1 == "completed")

  // The partitioner fails while the hub hands out what has waited, and does not see the rest.
  run partitionerFailureEndsTheHubTest =
    started("", 0, 2).then(givesFor(Fails)).then(givesFor(0)).then(consumerJoins).then(handlesOne(0))
      .then(hubHandles).expect(shown.cancelled and shown.call == 0).then(handlesOne(0))
      .then(handlesOne(0))
      .expect(invariant and quiet and shown.end0 == "completed")

  // Broken versions. Each run names the promise that catches it.
  run bugLosesTheWakeupTest =
    fallsAsleepTooLate("losesTheWakeup").expect(quiet and not(contract::consumersSetThePace(s, quiet)))

  run bugHidesTheQueueSizesTest =
    showsTheSizes("hidesTheQueueSizes").expect(not(contract::partitionerIsCalled(s, quiet)))

  run bugKeepsThePendingTest =
    waitsForTheFirst("keepsThePending").expect(quiet and not(contract::partitionerIsCalled(s, quiet)))

  run bugStartsAtOnceTest =
    started("startsAtOnce", 1, 2).expect(not(contract::bufferLimitsTheProducer(s, quiet)))

  run bugIgnoresTheBufferTest =
    fills("ignoresTheBuffer").expect(not(contract::bufferLimitsTheProducer(s, quiet)))

  // The contract lets the hub hear of each read, because users cannot tell why it asks. Only the replay
  // finds this one.
  run bugReportsEveryReadTest =
    fills("reportsEveryRead").then(asksFor(0, 1)).expect(shown.forHub == 1 and invariant)
      .then(hubHandles).expect(invariant and shown.asked)

  run bugKeepsThePlaceTest =
    othersGoOn("keepsThePlace").expect(quiet and not(contract::bufferLimitsTheProducer(s, quiet)))

  run bugAsksWithoutConsumersTest =
    lastOneLeavesAFullBuffer("asksWithoutConsumers").expect(not(contract::bufferLimitsTheProducer(s, quiet)))

  run bugPassesOverTheCancelledTest =
    joinsAfterACancelledOne("passesOverTheCancelled").expect(not(contract::partitionerIsCalled(s, quiet)))

  run bugCompletesTheNewcomerTest =
    joinsDuringTheDrain("completesTheNewcomer")
      .expect(shown.end1 == "completed" and not(contract::everybodyEnds(s, quiet)))

  run bugStaysOpenWithoutConsumersTest =
    started("staysOpenAlone", 0, 2).then(producerCompletes).then(consumerJoins).then(handlesOne(0))
      .then(hubHandles).then(handlesOne(0))
      .expect(quiet and not(contract::everybodyEnds(s, quiet)))

  run bugStaysOpenAfterTheLastConsumerTest =
    started("staysOpenAlone", 0, 2).then(attaches(0)).then(producerCompletes).then(asksFor(0, 1))
      .then(hubHandles).then(hubHandles).then(attaches(1))
      .expect(not(contract::everybodyEnds(s, quiet)))

  run bugForgetsThePendingTest =
    started("forgetsThePending", 0, 1).then(consumerJoins).then(producerFails).then(handlesOne(0))
      .expect(quiet and not(contract::everybodyEnds(s, quiet)))

  run bugIgnoresAStrangerTest =
    namesAStranger("ignoresAStranger").expect(quiet and not(contract::partitionerFailureEndsTheHub(s, quiet)))
}

// The model without its runs. Apalache translates every definition of the main module and spends most of its
// time on the runs otherwise.
module partition_hub_impl_verify {
  import partition_hub_impl as internals

  action init = internals::init
  action step = internals::step
  val invariant = and { internals::contractKept, internals::invariant }
}
