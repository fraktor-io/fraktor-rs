// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl

// How a BroadcastHub works inside: the messages between the stage of the hub and the stages of its
// consumers. The contract in broadcast_hub_contract.qnt says what users can rely on. This model feeds
// that contract with what its stages do, and checks that every order of the messages keeps it.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f),
// Hub.scala is stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala.
//
// - The hub starts, gives its callback to the consumers that wait for it, and asks its producer
//   unless it has to wait for consumers: 612-618, 929-938. `hubStarts`.
// - A consumer puts itself into the registrations or learns how the hub has ended: 917-927.
//   `consumerJoins`.
// - The hub handles one event after the other: 636-688. `hubHandles`, with one branch for each event.
// - `checkUnblock`, `unblockIfPossible` and `tryPull`: 628-632, 749-768. `unblock`, `tryPull`.
// - An element, the end or the failure comes from the producer: 620-626, 712-723, 801-811, 854-861.
//   `producerGives`, `producerCompletes`, `producerFails`.
// - The stage of the hub stops, by itself or by its materializer: 813-852. `stopHubStage`, `hubIsStopped`.
// - A consumer handles one command after the other: 929-938, 975-985. `consumerHandles`.
// - A consumer reads for its downstream: 864-867, 940-961. `serveOnce`.
// - A consumer stops, and either unregisters itself or is unregistered by the hub: 663-669, 965-973.
//   `stopReader` and `tellReader`.
//
// Changed on purpose, without a difference that anybody could see:
//
// - Offsets count from zero. Pekko starts just before the overflow of its counter (582-586), and the
//   Rust code does so as well.
// - The wheel (599-615) is a map from each attached consumer to the offset that it reported last. The
//   ring (588-598) is a formula: `slotAt` gives what a slot holds after it was written again, so a
//   consumer that falls out of the buffer reads a wrong element here as well.
// - A consumer reads all that it can in one step. A longer walk with smaller requests has the orders in
//   which something happens in between.
// - The hub hands its callback out in one step, where Pekko goes through an execution context.
// - The end mark is in place before the hub wakes a consumer. Pekko wakes first and moves its tail after
//   that (801-806). A consumer that reads in between finds nothing there, asks to be woken, and is.
// - When the last consumer leaves a full buffer that it has read, the hub empties every slot. Pekko
//   computes an empty range there (690-703) and keeps the elements until later ones replace them.
// - The hub unregisters a consumer that stopped before it heard of its offset (663-669) on the thread that
//   finds that out, where Pekko goes through the execution context of the materializer. Both only send
//   `Unregister` to the hub, and no lock is held then.
//
// What was checked. TLC has searched a version with two consumers, two elements, buffers of 1 and 2 and a
// start after none or one consumer completely: 839,449 states, depth 29, no violation. CI plays the runs
// and the broken versions here and on the Rust code. Its `quint verify` takes one step from every start
// state only, because the second one needs more time than CI has.
//
// Rust-specific transitions that Pekko has no counterpart for: none. A message to a stage that has
// stopped is dropped, and what waited in its mailbox goes with it, as in Pekko. `AsyncCallback` does
// both; async_callback_lifecycle.qnt describes it.
//
// `fault` names a broken version. `init` has none. Each run whose name starts with `bug` plays one and
// says which promise it breaks.
module broadcast_hub_internals {
  import stream_hub_types.* from "../interface/partition_hub_contract"
  import broadcast_hub_rules.* from "../interface/broadcast_hub_contract"

  pure val Names = Set(0, 1, 2)
  pure val MaxElements = 4
  pure val MaxWanted = 4

  type HubEvent =
      RegistrationPending
    | Unregister({ who: int, previous: int, last: int })
    | Advance({ who: int, previous: int })
    | NeedWakeup({ who: int, previous: int, current: int })

  type ConsumerEvent = HubReady | Wakeup | HubCompleted(End) | Initialize(int)

  type Hub = {
    started: bool,
    initialized: bool,
    // `Open` while the producer can still give something.
    upstream: End,
    // `Open` while the stage runs.
    ended: End,
    // The latest one first.
    registrations: List[int],
    // The attached consumers and the offset that each reported last.
    active: Set[int],
    places: int -> int,
    head: int,
    // Behind the last element, and behind the end marks that follow it.
    tail: int,
    inbox: List[HubEvent],
  }

  type Reader = {
    live: bool,
    knowsHub: bool,
    initialized: bool,
    published: int,
    offset: int,
    untilAdvance: int,
    inbox: List[ConsumerEvent],
    // What its downstream has seen.
    got: List[int],
    sawEnd: str,
  }

  type System = { s: Contract, hub: Hub, readers: int -> Reader, fault: str }

  // What the replay compares after each step.
  type Shown = {
    asked: bool, forHub: int, for0: int, for1: int, for2: int,
    got0: List[int], got1: List[int], got2: List[int], end0: str, end1: str, end2: str,
  }

  // The last step, so that a replay can repeat it. `init` has a variant of its own, because Apalache
  // cannot type a sum type of one variant.
  type LastAction =
      Began({ name: str, who: int, count: int })
    | Taken({ name: str, who: int, count: int })

  var lastAction: LastAction
  var system: System
  var shown: Shown

  val s: Contract = system.s

  pure def show(y: System): Shown = {
    pure val waiting = Names.mapBy(k => length(y.readers.get(k).inbox))
    {
      asked: y.s.observed.producer == Asked, forHub: length(y.hub.inbox),
      for0: waiting.get(0), for1: waiting.get(1), for2: waiting.get(2),
      got0: y.readers.get(0).got, got1: y.readers.get(1).got, got2: y.readers.get(2).got,
      end0: y.readers.get(0).sawEnd, end1: y.readers.get(1).sawEnd, end2: y.readers.get(2).sawEnd,
    }
  }

  pure def isBroken(y: System, fault: str): bool = y.fault == fault

  // Messages. A stopped stage takes none. A consumer that has stopped before it heard of its offset
  // cannot unregister itself, so the hub hears of that instead.
  pure def tellHub(y: System, event: HubEvent): System =
    if (y.hub.ended != Open) y
    else { ...y, hub: { ...y.hub, inbox: y.hub.inbox.append(event) } }

  pure def undo(y: System, who: int, start_: int): System =
    if (isBroken(y, "forgetsTheDetached")) y
    else tellHub(y, Unregister({ who: who, previous: start_, last: start_ }))

  pure def tellReader(y: System, who: int, event: ConsumerEvent): System = {
    pure val reader = y.readers.get(who)
    if (reader.live)
      { ...y, readers: y.readers.set(who, { ...reader, inbox: reader.inbox.append(event) }) }
    else match event {
      | Initialize(start_) => undo(y, who, start_)
      | _ => y
    }
  }

  // The consumer `who` stops: `postStop` first, then the messages that it has not handled go.
  pure def stopReader(y: System, who: int): System = {
    pure val reader = y.readers.get(who)
    pure val stopped =
      { ...y, readers: y.readers.set(who, { ...reader, live: false, inbox: [] }) }
    pure val told =
      if (reader.knowsHub and reader.initialized)
        tellHub(stopped, Unregister({ who: who, previous: reader.published, last: reader.offset }))
      else stopped
    reader.inbox.foldl(told, (acc, event) => match event {
      | Initialize(start_) => undo(acc, who, start_)
      | _ => acc
    })
  }

  // Its downstream sees `end`. Nobody can tell a stop from a completion there.
  pure def concludeReader(y: System, who: int, end: End): System = {
    pure val reader = y.readers.get(who)
    pure val seen = if (end == Failed) "failed" else "completed"
    { ...y, s: conclude(y.s, who, end), readers: y.readers.set(who, { ...reader, sawEnd: seen }) }
  }

  // Reading. The slot of `offset` holds the newest offset that was written to it.
  pure def slotAt(y: System, offset: int): int =
    offset + ((y.hub.tail - offset - 1) / y.s.buffer) * y.s.buffer

  type Served = { y: System, more: bool, ends: bool }

  // One `onPull`. `more` says that downstream pulls again, `ends` that the consumer has completed.
  pure def serveOnce(y: System, who: int): Served = {
    pure val reader = y.readers.get(who)
    pure val ready =
      reader.live and reader.knowsHub and reader.initialized and waits(y.s, who)
    if (not(ready)) { y: y, more: false, ends: false }
    else if (reader.offset == y.hub.tail or slotAt(y, reader.offset) < y.hub.head) {
      pure val event =
        NeedWakeup({ who: who, previous: reader.published, current: reader.offset })
      pure val waiting = { ...reader, published: reader.offset, untilAdvance: portion(y.s) }
      { y: tellHub({ ...y, readers: y.readers.set(who, waiting) }, event), more: false, ends: false }
    }
    else if (slotAt(y, reader.offset) >= y.s.given)
      { y: concludeReader(y, who, Completed), more: false, ends: true }
    else {
      pure val element = slotAt(y, reader.offset)
      pure val reports = reader.untilAdvance == 1 or isBroken(y, "reportsEveryRead")
      pure val heard = if (isBroken(y, "reportsEveryRead")) 1 else portion(y.s)
      pure val after = {
        ...reader, offset: reader.offset + 1, got: reader.got.append(element),
        published: if (reports) reader.published + heard else reader.published,
        untilAdvance: if (reports) portion(y.s) else reader.untilAdvance - 1,
      }
      pure val read = { ...y, s: deliver(y.s, who, element), readers: y.readers.set(who, after) }
      pure val told =
        if (reports) tellHub(read, Advance({ who: who, previous: reader.published })) else read
      { y: told, more: true, ends: false }
    }
  }

  // `onPull` again and again, until the consumer has to wait or its downstream has enough.
  pure def goOn(served: Served, who: int): System = {
    pure val last = range(0, MaxWanted + 1).foldl(served, (acc, _) =>
      if (acc.more) serveOnce(acc.y, who) else acc)
    if (last.ends) stopReader(last.y, who) else last.y
  }
  pure def serve(y: System, who: int): System = goOn(serveOnce(y, who), who)

  // The consumer reads once it knows the hub and its offset, whichever comes first.
  pure def answerIfReady(y: System, who: int): System = {
    pure val reader = y.readers.get(who)
    if (reader.knowsHub and reader.initialized) { ...y, s: answer(y.s, who) } else y
  }

  // Whatever the event tells, the consumer then reads for the demand that waits.
  pure def consumerTakes(y: System, who: int, event: ConsumerEvent): System = {
    pure val reader = y.readers.get(who)
    pure val told = match event {
      | HubReady => { ...reader, knowsHub: true }
      | Initialize(start_) => {
          ...reader, initialized: true, published: start_, offset: start_, untilAdvance: portion(y.s),
        }
      | _ => reader
    }
    match event {
      | HubCompleted(end) => stopReader(concludeReader(y, who, end), who)
      | _ => {
        pure val served =
          serveOnce(answerIfReady({ ...y, readers: y.readers.set(who, told) }, who), who)
        // The first element goes out before the hub hears of the registration.
        goOn(if (event == HubReady) { ...served, y: tellHub(served.y, RegistrationPending) } else served, who)
      }
    }
  }

  // The hub.
  pure def hubIsFull(y: System): bool = y.hub.tail - y.hub.head == y.s.buffer

  pure def tryPull(y: System): System =
    if (y.hub.initialized and y.hub.upstream == Open and y.s.observed.producer == NotAsked
      and not(hubIsFull(y))) { ...y, s: ask(y.s) }
    else y

  // `postStop`: whoever waits to be attached and whoever is attached hears of the end.
  pure def stopHubStage(y: System, end: End): System = {
    pure val stopped = { ...y, hub: { ...y.hub, ended: end, registrations: [], inbox: [] } }
    pure val told =
      if (isBroken(y, "forgetsThePending")) stopped
      else y.hub.registrations.foldl(stopped, (acc, k) => tellReader(acc, k, HubCompleted(end)))
    y.hub.active.fold(told, (acc, k) => tellReader(acc, k, HubCompleted(end)))
  }

  // Writes a slot and wakes the consumers that the hub knows to wait for it.
  pure def publish(y: System): System = {
    pure val written = { ...y, hub: { ...y.hub, tail: y.hub.tail + 1 } }
    y.hub.active.filter(k => y.hub.places.get(k) == y.hub.tail)
      .fold(written, (acc, k) => tellReader(acc, k, Wakeup))
  }

  pure def completeHub(y: System): System = {
    pure val marked = publish(y)
    if (y.hub.active == Set() and not(isBroken(y, "staysOpenAlone"))) stopHubStage(marked, Completed)
    else marked
  }

  // The consumer that stood at `left` is gone from there. If it held the hub back, the hub goes on
  // with its producer, or with the end mark that waited for a free slot.
  pure def unblock(y: System, left: int): System = {
    pure val slowest = y.hub.active.fold(y.hub.tail, (low, k) =>
      if (y.hub.places.get(k) < low) y.hub.places.get(k) else low)
    pure val oldestKept = if (isBroken(y, "passesTheSlowest")) left + 1 else slowest
    if (left != y.hub.head or oldestKept == y.hub.head) y
    else {
      pure val moved = { ...y, hub: { ...y.hub, head: oldestKept } }
      if (y.hub.upstream == Open) tryPull(moved)
      else if (isBroken(y, "losesTheWaitingEnd")) moved
      else completeHub(moved)
    }
  }

  pure def isAt(y: System, who: int, previous: int): bool =
    who.in(y.hub.active) and y.hub.places.get(who) == previous
  pure def moveTo(y: System, who: int, previous: int, offset: int): System =
    if (isAt(y, who, previous)) { ...y, hub: { ...y.hub, places: y.hub.places.set(who, offset) } } else y

  // Whether no consumer has news of its offset on the way.
  pure def hasHeardAll(y: System): bool = y.hub.inbox.select(event => match event {
    | RegistrationPending => false
    | _ => true
  }) == []

  pure def attachAll(y: System): System = {
    pure val from = if (isBroken(y, "startsAtTheNewest")) y.hub.tail else y.hub.head
    pure val heardAll = hasHeardAll(y)
    pure val taken = { ...y, hub: { ...y.hub, registrations: [] } }
    y.hub.registrations.foldl(taken, (acc, k) => {
      pure val hub =
        { ...acc.hub, active: acc.hub.active.union(Set(k)), places: acc.hub.places.set(k, from) }
      tellReader({ ...acc, s: attach(acc.s, k, from, heardAll), hub: hub }, k, Initialize(from))
    })
  }

  // What the event changes for its consumer, and the offset that the consumer has left, if any.
  type Heard = { y: System, left: List[int] }

  pure def removeFrom(y: System, who: int, previous: int, last: int): Heard = {
    pure val found = isAt(y, who, previous)
    pure val active = if (found) y.hub.active.exclude(Set(who)) else y.hub.active
    pure val removed =
      { ...y, s: if (found) remove(y.s, who) else y.s, hub: { ...y.hub, active: active } }
    if (active != Set()) { y: removed, left: [previous] }
    else if (y.hub.upstream != Open)
      { y: if (isBroken(y, "staysOpenAlone")) removed else stopHubStage(removed, Completed), left: [] }
    else if (y.hub.head == last or isBroken(y, "keepsWhatTheLastRead")) { y: removed, left: [] }
    else { y: tryPull({ ...removed, hub: { ...removed.hub, head: last } }), left: [] }
  }

  pure def hubTakes(y: System, event: HubEvent): System = {
    pure val heard = match event {
      | RegistrationPending => {
        pure val attached = attachAll(y)
        pure val begins = size(attached.hub.active) >= y.s.startAfter
        pure val ready =
          { ...attached, hub: { ...attached.hub, initialized: y.hub.initialized or begins } }
        { y: tryPull(ready), left: [] }
      }
      | Advance(told) => {
        pure val read = if (isBroken(y, "reportsEveryRead")) 1 else portion(y.s)
        { y: moveTo(y, told.who, told.previous, told.previous + read), left: [told.previous] }
      }
      | NeedWakeup(told) => {
        pure val moved = moveTo(y, told.who, told.previous, told.current)
        pure val missed = isAt(y, told.who, told.previous) and told.current != y.hub.tail
        pure val woken =
          if (missed and not(isBroken(y, "losesTheWakeup"))) tellReader(moved, told.who, Wakeup)
          else moved
        { y: woken, left: [told.previous] }
      }
      | Unregister(told) => removeFrom(y, told.who, told.previous, told.last)
    }
    if (heard.left == []) heard.y else unblock(heard.y, heard.left.head())
  }

  // The steps.
  action opened(fault: str, startAfter: int, buffer: int): bool = {
    pure val y: System = {
      s: start(Names, startAfter, buffer),
      hub: {
        started: false, initialized: false, upstream: Open, ended: Open, registrations: [],
        active: Set(), places: Names.mapBy(_ => 0), head: 0, tail: 0, inbox: [],
      },
      readers: Names.mapBy(_ => {
        live: false, knowsHub: false, initialized: false, published: 0, offset: 0, untilAdvance: 0,
        inbox: [], got: [], sawEnd: "",
      }),
      fault: fault,
    }
    all {
      system' = y, shown' = show(y),
      lastAction' = Began({ name: "opened", who: startAfter, count: buffer }),
    }
  }

  action init = {
    nondet buffer = Set(1, 2, 4).oneOf()
    nondet startAfter = Set(0, 1, 2).oneOf()
    opened("", startAfter, buffer)
  }

  action become(name: str, who: int, count: int, y: System): bool = all {
    system' = y, shown' = show(y), lastAction' = Taken({ name: name, who: who, count: count }),
  }

  action hubStarts = all {
    not(system.hub.started), system.hub.ended == Open,
    {
      val started = { ...system, hub: { ...system.hub, started: true } }
      val told = Names.fold(started, (acc, k) => tellReader(acc, k, HubReady))
      val pulls = s.startAfter == 0 or isBroken(system, "startsAtOnce")
      become("hubStarts", 0, 0, if (pulls) { ...told, s: ask(told.s) } else told)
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

  action producerGives = all {
    s.observed.producer == Asked, s.given < MaxElements,
    {
      val published = publish({ ...system, s: give(s) })
      become("producerGives", 0, s.given,
        if (hubIsFull(published)) published else { ...published, s: ask(published.s) })
    },
  }

  val producerRuns = system.hub.started and system.hub.ended == Open and system.hub.upstream == Open

  action producerCompletes = all {
    producerRuns,
    {
      val over =
        { ...system, s: endProducer(s, Completed), hub: { ...system.hub, upstream: Completed } }
      val waitsForRoom = hubIsFull(system) and not(isBroken(system, "marksTheEndWhileFull"))
      become("producerCompletes", 0, 0, if (waitsForRoom) over else completeHub(over))
    },
  }

  action producerFails = all {
    producerRuns,
    become("producerFails", 0, 0, stopHubStage(
      { ...system, s: endProducer(s, Failed), hub: { ...system.hub, upstream: Failed } }, Failed)),
  }

  action hubIsStopped = all {
    system.hub.started, system.hub.ended == Open,
    become("hubIsStopped", 0, 0, stopHubStage({ ...system, s: stopHub(s) }, Stopped)),
  }

  action consumerJoins = {
    val who = s.joined.size()
    val joined = { ...system, s: join(s, who) }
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
      val asked = { ...system, s: askFor(s, who, count) }
      become("asksFor", who, count, if (waits(s, who)) asked else serve(asked, who))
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
    become("leaves", who, 0, stopReader({ ...system, s: leave(s, who) }, who)),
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
  // nothing on its way has attached the consumers that run. Two kinds of leavers are left, as in Pekko:
  // the registration of one that stopped before it told the hub (929-938) waits until the next consumer
  // does, and one that knew its offset but not yet the hub (965-973) stays for ever. The contract allows
  // more to stay (`mayStay`), because nobody outside can tell the cases apart.
  pure def stays(reader: Reader): bool =
    reader.live or (reader.initialized and not(reader.knowsHub))
  val keepsNoLeaver = and {
    system.hub.ended != Open implies system.hub.registrations == [],
    (quiet and system.hub.ended == Open) implies and {
      system.hub.registrations.select(k => system.readers.get(k).live) == [],
      system.hub.active.forall(k => stays(system.readers.get(k))),
    },
  }

  // The hub never writes over a slot that an attached consumer may still read.
  val staysInTheBuffer = and {
    system.hub.tail - system.hub.head <= s.buffer,
    system.hub.ended == Open implies
      system.hub.active.forall(k => system.hub.head <= system.hub.places.get(k)),
  }

  // Everything that broadcast_hub_contract.qnt promises.
  val keepsTheContract = contractHolds(s, quiet)

  val invariant = and { keepsTheContract, keepsNoLeaver, staysInTheBuffer }

  // One consumer from its registration until it reads.
  action attaches(who: int): bool =
    consumerJoins.then(handlesOne(who)).then(hubHandles).then(handlesOne(who))

  action started(fault: str, startAfter: int, buffer: int): bool =
    opened(fault, startAfter, buffer).then(hubStarts)

  // HubSpec.scala:423-439.
  run everyConsumerGetsEverythingTest =
    started("", 0, 2).then(attaches(0)).then(attaches(1))
      .then(asksFor(0, 2)).then(asksFor(1, 1)).then(hubHandles).then(hubHandles)
      .then(producerGives).then(handlesOne(1)).then(handlesOne(0)).then(hubHandles).then(hubHandles)
      .then(hubHandles).then(producerGives).then(handlesOne(0)).then(handlesOne(1)).then(hubHandles)
      .then(asksFor(1, 1)).then(hubHandles)
      .expect(invariant and quiet and shown.got0 == [0, 1] and shown.got1 == [0, 1])

  // A consumer that ran before the hub did, HubSpec.scala:441-485.
  run startsAfterTwoConsumersTest =
    opened("", 2, 2).then(consumerJoins).then(asksFor(0, 1)).then(hubStarts)
      .then(handlesOne(0)).then(hubHandles).then(handlesOne(0)).then(hubHandles)
      .expect(invariant and quiet and not(shown.asked))
      .then(attaches(1)).expect(shown.asked)
      .then(producerGives).then(handlesOne(0)).expect(invariant and shown.got0 == [0])

  // An element comes while the news that the consumer waits is on its way.
  action fallsAsleepTooLate(fault: str): bool =
    started(fault, 0, 4).then(attaches(0)).then(producerGives).then(handlesOne(0))
      .then(asksFor(0, 2)).then(producerGives).then(hubHandles)

  run wakeupIsNotLostTest =
    fallsAsleepTooLate("").expect(shown.for0 == 1).then(handlesOne(0)).expect(invariant and quiet and shown.got0 == [0, 1])

  action fills(fault: str): bool =
    started(fault, 0, 4).then(attaches(0)).then(producerGives).then(handlesOne(0))
      .then(producerGives).then(producerGives).then(producerGives)

  // HubSpec.scala:537-550. The hub hears of half a buffer at a time.
  run hubHearsOfHalfABufferTest =
    fills("").expect(not(shown.asked)).then(asksFor(0, 1)).expect(shown.forHub == 0 and invariant and quiet)
      .then(asksFor(0, 1)).expect(shown.forHub == 1).then(hubHandles)
      .expect(invariant and quiet and shown.asked)

  // 655-657: a newcomer starts where the hub was told that the slowest one is, not where it really is.
  run newcomerStartsWhereTheHubWasToldTest =
    fills("").then(asksFor(0, 1)).then(attaches(1)).then(asksFor(1, 1))
      .expect(invariant and quiet and shown.got0 == [0] and shown.got1 == [0])

  action lastOneReadsAndLeaves(fault: str): bool =
    started(fault, 0, 4).then(attaches(0)).then(producerGives).then(producerGives)
      .then(handlesOne(0)).then(asksFor(0, 1)).then(leaves(0)).then(hubHandles).then(attaches(1))

  // HubSpec.scala:500-504. Nobody else has what the last consumer left.
  run nextConsumerStartsWhereTheLastStoppedTest =
    lastOneReadsAndLeaves("").then(asksFor(1, 1)).expect(invariant and quiet and shown.got1 == [1])

  action leavesUnheard(fault: str): bool =
    started(fault, 0, 1).then(consumerJoins).then(handlesOne(0)).then(hubHandles).then(leaves(0))

  // HubSpec.scala:680-749. The hub undoes what the consumer cannot undo itself.
  run leavesBeforeItHearsTest =
    leavesUnheard("").expect(shown.forHub == 1).then(hubHandles).expect(invariant and quiet)
      .then(consumerJoins).then(leaves(1)).then(consumerJoins).then(handlesOne(2)).then(hubHandles)
      .expect(shown.forHub == 1).then(hubHandles).then(handlesOne(2)).then(producerGives)
      .then(handlesOne(2)).then(asksFor(2, 1)).then(hubHandles)
      .expect(invariant and quiet and shown.got2 == [0])

  // The race that the contract allows (`mayStay`).
  run staysAfterItLeftTest =
    opened("", 0, 1).then(consumerJoins).then(consumerJoins).then(hubStarts).then(handlesOne(1))
      .then(hubHandles).then(leaves(0)).expect(shown.forHub == 1).then(hubHandles)
      .then(handlesOne(1)).expect(invariant and quiet)

  // HubSpec.scala:620-645, #2512: the hub ends without consumers, and remembers.
  run completesWithoutConsumersTest =
    started("", 0, 2).then(producerGives).then(producerCompletes).expect(system.hub.ended == Completed)
      .then(consumerJoins).expect(invariant and quiet and shown.end0 == "completed")

  run completesAfterTheLastConsumerTest =
    started("", 0, 2).then(attaches(0)).then(asksFor(0, 1)).then(hubHandles).then(producerGives)
      .then(handlesOne(0)).then(producerCompletes).then(asksFor(0, 1)).then(hubHandles)
      .then(hubHandles).expect(invariant and quiet and shown.end0 == "completed")
      .then(consumerJoins).expect(invariant and shown.end1 == "completed")

  action completesWhileFull(fault: str): bool =
    started(fault, 0, 1).then(attaches(0)).then(producerGives).then(handlesOne(0))
      .then(producerCompletes)

  // The end mark waits for a free slot.
  run fullHubCompletesLaterTest =
    completesWhileFull("").then(asksFor(0, 2)).expect(shown.got0 == [0] and shown.end0 == "")
      .then(hubHandles).then(hubHandles).then(handlesOne(0)).then(hubHandles)
      .expect(invariant and quiet and shown.end0 == "completed" and system.hub.ended == Completed)

  // HubSpec.scala:590-618 and 647-656. The failure overtakes the element that waits.
  run failureReachesEverybodyTest =
    started("", 0, 2).then(attaches(0)).then(producerGives).then(consumerJoins).then(producerFails)
      .then(handlesOne(0)).then(handlesOne(0)).then(handlesOne(1)).then(handlesOne(1))
      .then(consumerJoins).expect(invariant and quiet and shown.got0 == [])
      .expect(shown.end0 == "failed" and shown.end1 == "failed" and shown.end2 == "failed")

  // HubSpec.scala:658-678.
  run stopReachesEverybodyTest =
    started("", 0, 2).then(attaches(0)).then(consumerJoins).then(hubIsStopped)
      .then(handlesOne(0)).then(handlesOne(1)).then(handlesOne(1)).then(consumerJoins)
      .expect(invariant and quiet and shown.end0 == "completed")
      .expect(shown.end1 == "completed" and shown.end2 == "completed")

  // Broken versions. Each run names the promise that catches it.
  run bugLosesTheWakeupTest =
    fallsAsleepTooLate("losesTheWakeup").expect(quiet and not(consumersSetThePace(s, quiet)))

  // #2512.
  run bugStaysOpenWithoutConsumersTest =
    started("staysOpenAlone", 0, 2).then(producerCompletes).then(attaches(0))
      .expect(quiet and not(everybodyEnds(s, quiet)))

  run bugStaysOpenAfterTheLastConsumerTest =
    started("staysOpenAlone", 0, 2).then(attaches(0)).then(producerCompletes).then(handlesOne(0))
      .then(asksFor(0, 1)).then(hubHandles).then(attaches(1))
      .expect(quiet and not(everybodyEnds(s, quiet)))

  // #2556.
  run bugReportsEveryReadTest =
    fills("reportsEveryRead").then(asksFor(0, 1)).then(hubHandles)
      .expect(not(slowestLimitsTheProducer(s, quiet)))

  // #2558.
  run bugStartsAtOnceTest =
    started("startsAtOnce", 1, 2).expect(not(slowestLimitsTheProducer(s, quiet)))

  run bugPassesTheSlowestTest =
    started("passesTheSlowest", 0, 1).then(attaches(0)).then(attaches(1)).then(producerGives)
      .then(asksFor(1, 1)).then(hubHandles).then(producerGives).then(asksFor(0, 1))
      .expect(shown.got0 == [1] and not(everyElementInOrder(s)))

  run bugStartsAtTheNewestTest =
    started("startsAtTheNewest", 0, 2).then(producerGives).then(attaches(0)).then(asksFor(0, 1))
      .expect(not(newcomersStartInPlace(s)))

  run bugKeepsWhatTheLastReadTest =
    lastOneReadsAndLeaves("keepsWhatTheLastRead").then(asksFor(1, 1))
      .expect(shown.got1 == [0] and not(newcomersStartInPlace(s)))

  // #2559.
  run bugForgetsTheDetachedTest =
    leavesUnheard("forgetsTheDetached")
      .expect(quiet and not(keepsNoLeaver))

  run bugForgetsThePendingTest =
    started("forgetsThePending", 0, 1).then(consumerJoins).then(producerFails).then(handlesOne(0))
      .expect(quiet and not(everybodyEnds(s, quiet)))

  run bugMarksTheEndWhileFullTest =
    completesWhileFull("marksTheEndWhileFull").then(asksFor(0, 1))
      .expect(shown.got0 == [] and not(everybodyEnds(s, quiet)) and not(staysInTheBuffer))

  // The consumer reads up to the end mark, and only that one is missing.
  run bugLosesTheWaitingEndTest =
    started("losesTheWaitingEnd", 0, 2).then(attaches(0)).then(producerGives).then(handlesOne(0))
      .then(producerGives).then(producerCompletes).then(asksFor(0, 1)).then(hubHandles).then(asksFor(0, 2))
      .expect(shown.got0 == [0, 1] and shown.end0 == "").then(hubHandles).then(hubHandles)
      .expect(quiet and not(everybodyEnds(s, quiet)))
}

// The model without its runs. Apalache translates every definition of the main module and spends most of its
// time on the runs otherwise.
module broadcast_hub_internals_verify {
  import broadcast_hub_internals as internals

  action init = internals::init
  action step = internals::step
  val invariant = internals::invariant
}
