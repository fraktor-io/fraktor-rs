// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl

// How a MergeHub works inside: one queue between the stages of its producers and the stage of the hub,
// and the messages back. The contract in merge_hub_contract.qnt says what users can rely on. This model
// feeds that contract with what its stages do, and checks that every order of the messages keeps it.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f),
// Hub.scala is stream/src/main/scala/org/apache/pekko/stream/scaladsl/Hub.scala.
//
// - A producer starts: it registers and asks its upstream at once, or it is refused: 384-400.
//   `producerJoins`.
// - A producer hands over an element, and asks again while it has demand: 406-414. `producerGives`.
// - A producer ends: 401-404, 417-423. `producerEnds` for a completion and for a failure.
// - A producer hears of new demand or of the end of the hub: 425-431. `producerHandles`.
// - Whoever puts an event into the queue wakes a hub that waits for one: 306-343. `enqueue`.
// - The hub reads the queue while its consumer asks: 263-299. `readOnce`, `read`.
// - The hub is woken or told to drain: 239-253. `hubHandles`.
// - The hub completes when a drain has nothing more to wait for: 257-261. `completeWhenDrained`.
// - The stage of the hub stops: 346-364. `stopHubStage`.
//
// Changed on purpose, without a difference that anybody could see:
//
// - A producer looks at the hub and registers in one step, as the Rust code does under one lock. In
//   Pekko something can happen in between (386-397), so that a drain may complete the hub and cancel a
//   producer that it has just taken on. The contract allows that (`late`); here it does not happen.
// - The hub finds the queue empty and says that it waits in one step, so it need not look twice
//   (290-296).
// - The consumer takes all that it has asked for in one step. A longer walk with smaller requests has
//   the orders in which something happens in between.
//
// Rust-specific transitions that Pekko has no counterpart for: none. A message to a stage that has
// stopped is dropped, and what waited in its mailbox goes with it, as in Pekko.
//
// `fault` names a broken version. `init` has none. Each run whose name starts with `bug` plays one and
// says which promise it breaks.
module merge_hub_internals_defs {
  import stream_hub_types.* from "../interface/partition_hub_contract"
  import merge_hub_rules.* from "../interface/merge_hub_contract"

  pure val Names = Set("a", "b", "c")
  pure val MaxGiven = 4
  pure val MaxWanted = 4

  type Event = Register(str) | Sent(Element) | Deregister(str)
  type HubMessage = Woken | Drain
  type Command = Demand(int) | Cancel

  type Hub = {
    started: bool,
    // `Open` while the stage runs.
    ended: End,
    queue: List[Event],
    // The hub has found the queue empty and waits.
    waits: bool,
    drains: bool,
    // The producers whose registration the hub has read, and how many of their elements it hands on
    // before it sends new demand.
    inputs: Set[str],
    untilSignal: str -> int,
    inbox: List[HubMessage],
  }

  type Producer = {
    live: bool,
    demand: int,
    // Its upstream has been asked and has not answered.
    pulled: bool,
    inbox: List[Command],
  }

  type System = { s: Contract, hub: Hub, producers: str -> Producer, fault: str }

  // What the replay compares after each step.
  type Shown = {
    askedA: bool, askedB: bool, askedC: bool, goneA: bool, goneB: bool, goneC: bool,
    forHub: int, forA: int, forB: int, forC: int, got: List[int], end: str,
  }

  // The last step, so that a replay can repeat it. `init` has a variant of its own, because Apalache
  // cannot type a sum type of one variant.
  type LastAction =
      Began({ name: str, who: str, count: int, limit: int })
    | Taken({ name: str, who: str, count: int, limit: int })

  pure def codeOf(e: Element): int =
    e.nth + (if (e.from == "a") 0 else if (e.from == "b") 10 else 20)

  pure def show(y: System): Shown = {
    pure val waiting = Names.mapBy(k => length(y.producers.get(k).inbox))
    pure val o = y.s.observed
    {
      askedA: "a".in(o.asking), askedB: "b".in(o.asking), askedC: "c".in(o.asking),
      goneA: "a".in(o.cancelled), goneB: "b".in(o.cancelled), goneC: "c".in(o.cancelled),
      // The messages for a hub that has not started are not delivered yet.
      forHub: if (y.hub.started) length(y.hub.inbox) else 0,
      forA: waiting.get("a"), forB: waiting.get("b"), forC: waiting.get("c"),
      got: o.received.foldl([], (acc, e) => acc.append(codeOf(e))),
      end: if (o.end == Completed) "completed" else if (o.end == Failed) "failed" else "",
    }
  }

  pure def isBroken(y: System, fault: str): bool = y.fault == fault

  // Messages. A stopped stage takes none.
  pure def tellHub(y: System, message: HubMessage): System =
    if (y.hub.ended != Open) y
    else { ...y, hub: { ...y.hub, inbox: y.hub.inbox.append(message) } }

  pure def tellProducer(y: System, who: str, command: Command): System = {
    pure val producer = y.producers.get(who)
    if (not(producer.live)) y
    else {
      ...y, producers: y.producers.set(who, { ...producer, inbox: producer.inbox.append(command) }),
    }
  }

  pure def enqueue(y: System, event: Event): System =
    if (y.hub.ended != Open) y
    else {
      pure val sent = { ...y, hub: { ...y.hub, queue: y.hub.queue.append(event), waits: false } }
      if (y.hub.waits) tellHub(sent, Woken) else sent
    }

  // The producer `who`. `postStop` tells the hub, and the messages that it has not handled go.
  pure def stopProducer(y: System, who: str): System = {
    pure val stopped = { ...y.producers.get(who), live: false, pulled: false, inbox: [] }
    enqueue({ ...y, producers: y.producers.set(who, stopped) }, Deregister(who))
  }

  pure def pullWithDemand(y: System, who: str): System = {
    pure val producer = y.producers.get(who)
    if (producer.demand == 0) y
    else {
      ...y, s: ask(y.s, who),
      producers: y.producers.set(who, { ...producer, demand: producer.demand - 1, pulled: true }),
    }
  }

  pure def producerTakes(y: System, who: str, command: Command): System = {
    pure val producer = y.producers.get(who)
    match command {
      | Cancel => stopProducer({ ...y, s: cancel(y.s, who) }, who)
      | Demand(more) => {
        pure val told =
          { ...y, producers: y.producers.set(who, { ...producer, demand: producer.demand + more }) }
        if (producer.pulled) told else pullWithDemand(told, who)
      }
    }
  }

  // The hub. `postStop` cancels the producers whose registration nobody has read, and the others.
  pure def stopHubStage(y: System): System = {
    pure val ended = if (y.s.observed.end == Open) Completed else y.s.observed.end
    pure val stopped =
      { ...y, hub: { ...y.hub, ended: ended, queue: [], waits: false, inbox: [] } }
    pure val told = y.hub.queue.foldl(stopped, (acc, event) => match event {
      | Register(who) => if (isBroken(y, "forgetsThePending")) acc else tellProducer(acc, who, Cancel)
      | _ => acc
    })
    if (isBroken(y, "forgetsTheConnected")) told
    else y.hub.inputs.fold(told, (acc, who) => tellProducer(acc, who, Cancel))
  }

  pure def endHub(y: System, end: End): System = stopHubStage({ ...y, s: endWith(y.s, end) })

  pure def completeWhenDrained(y: System): System = {
    pure val nothingWaits = y.hub.queue == [] or isBroken(y, "dropsWhatWaits")
    if (y.hub.ended == Open and y.hub.drains and y.hub.inputs == Set() and nothingWaits)
      { ...y, s: endWith(y.s, Completed), hub: { ...y.hub, ended: Completed, queue: [], waits: false, inbox: [] } }
    else y
  }

  // The hub hands on an element. Every `portion` of them it sends its producer new demand.
  pure def handOn(y: System, element: Element): System = {
    pure val who = element.from
    pure val count = if (isBroken(y, "signalsEveryElement")) 1 else y.hub.untilSignal.get(who)
    pure val left = if (count == 1) portion(y.s) else count - 1
    pure val counted = {
      ...y, s: deliver(y.s, element), hub: { ...y.hub, untilSignal: y.hub.untilSignal.set(who, left) },
    }
    if (count == 1) tellProducer(counted, who, Demand(portion(y.s))) else counted
  }

  type Reading = { y: System, more: bool }

  // One event from the queue. `more` says that the hub goes on, also because its consumer asks again.
  pure def readOnce(y: System, event: Event): Reading =
    if (y.hub.ended != Open) { y: y, more: false }
    else {
      pure val taken = { ...y, hub: { ...y.hub, queue: y.hub.queue.tail(), waits: false } }
      match event {
        | Sent(element) => {
          pure val after = handOn(taken, element)
          { y: after, more: consumerWaits(after.s) }
        }
        | Register(who) => {
          pure val known = {
            ...taken, hub: {
              ...taken.hub, inputs: taken.hub.inputs.union(Set(who)),
              untilSignal: taken.hub.untilSignal.set(who, portion(y.s)),
            },
          }
          // #2545: the producer could not send before.
          { y: if (isBroken(y, "asksAfterRegistration")) pullWithDemand(known, who) else known, more: true }
        }
        | Deregister(who) => {
          pure val left =
            if (isBroken(y, "keepsTheLeaver")) taken.hub.inputs else taken.hub.inputs.exclude(Set(who))
          { y: completeWhenDrained({ ...taken, hub: { ...taken.hub, inputs: left } }), more: true }
        }
      }
    }

  pure def read(y: System): System = {
    pure val drained = y.hub.queue.foldl({ y: y, more: y.hub.ended == Open }, (acc, event) =>
      if (acc.more) readOnce(acc.y, event) else acc)
    if (not(drained.more) or drained.y.hub.ended != Open) drained.y
    else {
      pure val waits = not(isBroken(drained.y, "forgetsToWait"))
      completeWhenDrained({ ...drained.y, hub: { ...drained.y.hub, waits: waits } })
    }
  }

  pure def hubTakes(y: System, message: HubMessage): System = match message {
    | Woken => if (consumerWaits(y.s)) read(y) else y
    | Drain => {
      pure val draining = { ...y, s: beginDrain(y.s), hub: { ...y.hub, drains: true } }
      if (isBroken(y, "completesOnlyWhenAsked")) draining else completeWhenDrained(draining)
    }
  }

  pure def initialSystem(fault: str, perProducer: int, total: int): System = {
    s: start(perProducer, total),
    hub: {
      started: false, ended: Open, queue: [], waits: false, drains: false,
      inputs: Set(), untilSignal: Names.mapBy(_ => portion(start(perProducer, total))), inbox: [],
    },
    producers: Names.mapBy(_ => { live: false, demand: perProducer, pulled: false, inbox: [] }),
    fault: fault,
  }

  pure def hubRunsOf(y: System): bool = y.hub.started and y.hub.ended == Open

  pure def presentOf(y: System): Set[str] = Names.filter(k => y.producers.get(k).live)

  pure def joinNext(y: System, who: str): System = {
    pure val joined = { ...y, s: join(y.s, who) }
    pure val drains = y.hub.drains and not(isBroken(y, "admitsWhileDraining"))
    pure val full = isFull(y.s) and not(isBroken(y, "admitsWhenFull"))
    pure val registered = enqueue({
      ...joined, producers: y.producers.set(who, { ...y.producers.get(who), live: true }),
    }, Register(who))
    if (y.hub.ended != Open or drains or full) stopProducer({ ...joined, s: cancel(joined.s, who) }, who)
    else if (isBroken(y, "asksAfterRegistration")) registered
    else pullWithDemand(registered, who)
  }

  pure def giveNext(y: System, who: str, element: Element): System = {
    pure val producer = y.producers.get(who)
    pullWithDemand(enqueue({
      ...y, s: give(y.s, element),
      producers: y.producers.set(who, { ...producer, pulled: false }),
    }, Sent(element)), who)
  }

  pure def endNext(y: System, name: str, who: str): System = {
    pure val left = stopProducer({ ...y, s: finish(y.s, who) }, who)
    if (name == "producerFails" and isBroken(y, "failsWithItsProducer")) endHub(left, Failed) else left
  }

  pure def askNext(y: System, count: int): System = {
    // The consumer pulls only once, however much it asks for.
    pure val asked = { ...y, s: askFor(y.s, count) }
    if (consumerWaits(y.s)) asked else read(asked)
  }

  // No message is on its way.
  pure def quietOf(y: System): bool = and {
    y.hub.started, y.hub.inbox == [], Names.forall(k => y.producers.get(k).inbox == []),
  }

  // The hub holds on to nobody that has left (#2559): 285-286. It hears of that when it reads its queue,
  // and an ended hub has no queue.
  pure def keepsNoLeaverOf(y: System): bool = and {
    (y.hub.ended == Open and y.hub.queue == []) implies
      y.hub.inputs.forall(k => y.producers.get(k).live),
    y.hub.ended != Open implies y.hub.queue == [],
  }

  // Every place in the buffer of a producer is free to use, has been asked for, waits for the consumer,
  // or comes back with the next signal (#2471).
  pure def isAccounted(y: System, who: str): bool = {
    pure val producer = y.producers.get(who)
    pure val unread = y.hub.queue.select(event => match event {
      | Sent(element) => element.from == who
      | _ => false
    }).length()
    pure val onItsWay = producer.inbox.foldl(0, (sum, command) => match command {
      | Demand(more) => sum + more
      | Cancel => sum
    })
    producer.demand + (if (producer.pulled) 1 else 0) + unread + onItsWay
      + portion(y.s) - y.hub.untilSignal.get(who) == y.s.perProducer
  }

  pure def demandIsAccountedOf(y: System): bool =
    y.hub.ended == Open implies presentOf(y).forall(who => isAccounted(y, who))

  pure def invariantOf(y: System): bool =
    and { contractHolds(y.s, quietOf(y)), keepsNoLeaverOf(y), demandIsAccountedOf(y) }
}

module merge_hub_internals {
  import stream_hub_types.* from "../interface/partition_hub_contract"
  import merge_hub_rules.* from "../interface/merge_hub_contract"
  import merge_hub_internals_defs.*

  var lastAction: LastAction
  var system: System
  var shown: Shown

  val s: Contract = system.s

  // The steps.
  action opened(fault: str, perProducer: int, total: int): bool = {
    pure val y: System = initialSystem(fault, perProducer, total)
    all {
      system' = y, shown' = show(y),
      lastAction' = Began({ name: "opened", who: "", count: perProducer, limit: total }),
    }
  }

  action init = {
    nondet perProducer = Set(1, 2, 3).oneOf()
    nondet total = Set(0, 1, 2).oneOf()
    opened("", perProducer, total)
  }

  action become(name: str, who: str, count: int, y: System): bool = all {
    system' = y, shown' = show(y),
    lastAction' = Taken({ name: name, who: who, count: count, limit: 0 }),
  }

  val hubRuns = hubRunsOf(system)

  action hubStarts = all {
    not(system.hub.started),
    become("hubStarts", "", 0, { ...system, hub: { ...system.hub, started: true } }),
  }

  action hubHandles = all {
    hubRuns, system.hub.inbox != [],
    become("hubHandles", "", 0,
      hubTakes({ ...system, hub: { ...system.hub, inbox: system.hub.inbox.tail() } },
        system.hub.inbox.head())),
  }

  action handlesOne(who: str): bool = {
    val producer = system.producers.get(who)
    all {
      producer.inbox != [],
      become("producerHandles", who, 0,
        producerTakes({
          ...system, producers: system.producers.set(who, { ...producer, inbox: producer.inbox.tail() }),
        }, who, producer.inbox.head())),
    }
  }
  action producerHandles = {
    nondet who = Names.filter(k => system.producers.get(k).inbox != []).oneOf()
    handlesOne(who)
  }

  action joinOf(who: str): bool = all {
    not(who.in(s.joined)),
    become("producerJoins", who, 0, joinNext(system, who)),
  }
  // Names are alike, so one order of them is enough.
  action producerJoins =
    any { joinOf("a"), all { "a".in(s.joined), joinOf("b") }, all { "b".in(s.joined), joinOf("c") } }

  action giveOf(who: str): bool = {
    val element = nextOf(s, who)
    val producer = system.producers.get(who)
    all {
      producer.pulled, s.given.length() < MaxGiven,
      become("producerGives", who, codeOf(element), giveNext(system, who, element)),
    }
  }
  val present = presentOf(system)
  action producerGives = { nondet who = present.oneOf() giveOf(who) }

  action endOf(name: str, who: str): bool = all {
    who.in(present),
    become(name, who, 0, endNext(system, name, who)),
  }
  action producerEnds = {
    nondet who = present.oneOf()
    nondet name = Set("producerCompletes", "producerFails").oneOf()
    endOf(name, who)
  }

  action asksFor(count: int): bool = all {
    hubRuns, s.wanted + count <= MaxWanted,
    become("asksFor", "", count, askNext(system, count)),
  }
  action consumerAsks = { nondet count = Set(1, 2).oneOf() asksFor(count) }

  // The consumer runs in the interpreter of the hub, so the hub hears at once.
  action hubEnds(name: str): bool =
    all { hubRuns, become(name, "", 0, stopHubStage({ ...system, s: close(leave(s)) })) }
  action consumerLeaves = hubEnds("consumerLeaves")
  action hubIsStopped = hubEnds("hubIsStopped")

  action drainIsCalled = all {
    not(s.drainCalled), become("drainIsCalled", "", 0, tellHub({ ...system, s: callDrain(s) }, Drain)),
  }

  action step = any {
    hubStarts, hubHandles, producerHandles, producerJoins, producerGives, consumerAsks,
    any { producerEnds, any { drainIsCalled, any { consumerLeaves, hubIsStopped } } },
  }

  val quiet = quietOf(system)
  val keepsNoLeaver = keepsNoLeaverOf(system)
  val demandIsAccounted = demandIsAccountedOf(system)
  // Everything that merge_hub_contract.qnt promises.
  val keepsTheContract = contractHolds(s, quiet)

  val invariant = and { keepsTheContract, keepsNoLeaver, demandIsAccounted }

  action started(fault: str, perProducer: int, total: int): bool =
    opened(fault, perProducer, total).then(hubStarts)

  // HubSpec.scala:48-54.
  run elementsArriveInTheirOrderTest =
    started("", 2, 0).then(joinOf("a")).then(joinOf("b")).then(giveOf("a")).then(giveOf("b"))
      .then(asksFor(2)).expect(shown.got == [0, 10] and invariant)
      .then(handlesOne("a")).then(handlesOne("b")).then(giveOf("b"))
      .expect(invariant and quiet)

  // The producer comes, and sends, before the hub runs (#2545).
  run sendsBeforeTheHubReadsTest =
    opened("", 2, 0).then(joinOf("a")).then(giveOf("a")).then(giveOf("a")).expect(not(shown.askedA))
      .then(hubStarts).then(asksFor(1)).then(handlesOne("a"))
      .expect(invariant and quiet and shown.got == [0] and shown.askedA)

  // HubSpec.scala:102-153.
  run portionsOfHalfTheBufferTest =
    started("", 3, 0).then(joinOf("a")).then(giveOf("a")).then(giveOf("a")).then(giveOf("a"))
      .expect(invariant and quiet and not(shown.askedA))
      .then(asksFor(1)).expect(invariant and quiet and shown.forA == 0)
      .then(asksFor(1)).expect(shown.forA == 1)
      .then(handlesOne("a")).then(giveOf("a")).expect(invariant and quiet and shown.askedA)

  // The hub waits, and the next event wakes it once.
  action wakes(fault: str): bool =
    started(fault, 1, 0).then(asksFor(2)).then(joinOf("a")).then(giveOf("a"))
  run aWaitingHubIsWokenTest =
    wakes("").expect(shown.forHub == 1).then(hubHandles).expect(shown.got == [0])
      .then(handlesOne("a")).then(giveOf("a")).then(hubHandles).then(handlesOne("a"))
      .expect(invariant and quiet and shown.got == [0, 1])

  // The hub is woken for the registration, and the element behind it waits for a request.
  action wokenWithoutRequest(fault: str): bool =
    started(fault, 2, 0).then(asksFor(1)).then(joinOf("a")).then(giveOf("a")).then(hubHandles)
      .then(giveOf("a"))
  run anElementWaitsForARequestTest =
    wokenWithoutRequest("").then(handlesOne("a"))
      .expect(invariant and quiet and shown.got == [0] and shown.forHub == 0)
      .then(asksFor(1)).expect(invariant and shown.got == [0, 1])

  // HubSpec.scala:155-250.
  action fills(fault: str): bool =
    started(fault, 2, 1).then(joinOf("a")).then(giveOf("a")).then(joinOf("b"))
  run aFullHubRefusesNewcomersTest =
    fills("").expect(invariant and shown.goneB).then(giveOf("a")).then(asksFor(2))
      .then(handlesOne("a")).then(handlesOne("a")).then(joinOf("c")).then(giveOf("a"))
      .expect(invariant and shown.askedC and not(shown.goneA))

  // HubSpec.scala:308-330.
  action failsAlone(fault: str): bool =
    started(fault, 1, 0).then(joinOf("a")).then(giveOf("a")).then(endOf("producerFails", "a"))
  run producersComeAndGoTest =
    failsAlone("").then(joinOf("b")).then(giveOf("b")).then(endOf("producerCompletes", "b")).then(asksFor(3))
      .expect(invariant and quiet and shown.got == [0, 10] and shown.end == "" and system.hub.inputs == Set())

  // HubSpec.scala:332-408.
  action drains(fault: str): bool =
    started(fault, 2, 0).then(joinOf("a")).then(giveOf("a")).then(asksFor(1)).then(handlesOne("a"))
      .then(drainIsCalled).then(hubHandles)
  run aDrainWaitsForItsProducersTest =
    drains("").then(joinOf("b")).expect(invariant and shown.goneB and shown.end == "")
      .then(giveOf("a")).then(endOf("producerCompletes", "a")).expect(shown.end == "")
      .then(asksFor(1)).expect(invariant and quiet and shown.got == [0, 1] and shown.end == "")
      .then(asksFor(1)).expect(invariant and quiet and shown.end == "completed")

  // HubSpec.scala:410-418. Nobody has to ask.
  run aDrainWithoutProducersEndsAtOnceTest =
    opened("", 1, 0).then(drainIsCalled).then(hubStarts).then(hubHandles)
      .expect(invariant and quiet and shown.end == "completed")
      .then(joinOf("a")).expect(invariant and quiet and shown.goneA)

  // The registration that waits keeps the hub open.
  action drainsBehindAnElement(fault: str): bool =
    started(fault, 1, 0).then(joinOf("a")).then(giveOf("a")).then(drainIsCalled).then(hubHandles)
  run aDrainReadsWhatWaitsTest =
    drainsBehindAnElement("").expect(invariant and quiet and shown.end == "")
      .then(endOf("producerCompletes", "a")).then(asksFor(2))
      .expect(invariant and quiet and shown.got == [0] and shown.end == "completed")

  // HubSpec.scala:56-63 and 77-100.
  action ends(fault: str, name: str): bool =
    started(fault, 1, 0).then(joinOf("a")).then(giveOf("a")).then(asksFor(1)).then(joinOf("b"))
      .then(hubEnds(name))
  run everybodyIsReleasedTest =
    ends("", "consumerLeaves").then(handlesOne("a")).then(handlesOne("a")).then(handlesOne("b"))
      .then(joinOf("c"))
      .expect(invariant and quiet and shown.goneA and shown.goneB and shown.goneC)
  run aStoppedHubReleasesEverybodyTest =
    ends("", "hubIsStopped").then(handlesOne("b")).then(handlesOne("a")).then(giveOf("a"))
      .then(handlesOne("a")).expect(invariant and quiet and shown.goneA and shown.goneB)

  // Broken versions. Each run names the promise that catches it.
  run bugForgetsToWaitTest =
    wakes("forgetsToWait").expect(quiet and not(consumerSetsThePace(s, quiet)))

  // #2545.
  run bugAsksAfterRegistrationTest =
    started("asksAfterRegistration", 1, 0).then(joinOf("a"))
      .expect(quiet and not(newcomersAreDecided(s, quiet)))

  // #2471.
  run bugSignalsEveryElementTest =
    started("signalsEveryElement", 3, 0).then(joinOf("a")).then(giveOf("a")).then(giveOf("a"))
      .then(giveOf("a")).then(asksFor(1)).then(handlesOne("a"))
      .expect(not(producerBufferKept(s, quiet)) and not(demandIsAccounted))

  run bugAdmitsWhenFullTest = fills("admitsWhenFull").expect(not(newcomersAreDecided(s, quiet)))

  run bugAdmitsWhileDrainingTest =
    drains("admitsWhileDraining").then(joinOf("b")).expect(not(newcomersAreDecided(s, quiet)))

  run bugFailsWithItsProducerTest =
    failsAlone("failsWithItsProducer").expect(not(onlyADrainEnds(s)))

  run bugDropsWhatWaitsTest =
    drainsBehindAnElement("dropsWhatWaits").expect(not(onlyADrainEnds(s)))

  run bugCompletesOnlyWhenAskedTest =
    started("completesOnlyWhenAsked", 1, 0).then(drainIsCalled).then(hubHandles)
      .expect(quiet and not(drainEnds(s, quiet)))

  // #2559.
  run bugKeepsTheLeaverTest =
    drainsBehindAnElement("keepsTheLeaver").then(endOf("producerCompletes", "a")).then(asksFor(2))
      .expect(quiet and not(drainEnds(s, quiet)) and not(keepsNoLeaver))

  run bugForgetsThePendingTest =
    ends("forgetsThePending", "consumerLeaves").then(handlesOne("a")).then(handlesOne("a"))
      .expect(quiet and not(everyProducerIsReleased(s, quiet)))

  run bugForgetsTheConnectedTest =
    ends("forgetsTheConnected", "consumerLeaves").then(handlesOne("a")).then(handlesOne("b"))
      .expect(quiet and not(everyProducerIsReleased(s, quiet)))
}

// The model without its runs or replay-only projection (`shown`/`lastAction`). Apalache otherwise
// inlines `show(y)` across every transition, multiplying the AST size without changing the state space.
module merge_hub_internals_verify {
  import merge_hub_rules as contract from "../interface/merge_hub_contract"
  import merge_hub_internals_defs.*

  var system: System
  var seen: contract::Contract

  action become(y: System): bool = all {
    system' = y,
    seen' = y.s,
  }

  action init = {
    nondet perProducer = Set(1, 2, 3).oneOf()
    nondet total = Set(0, 1, 2).oneOf()
    become(initialSystem("", perProducer, total))
  }

  action hubStarts = all {
    not(system.hub.started),
    become({ ...system, hub: { ...system.hub, started: true } }),
  }

  action hubHandles = all {
    hubRunsOf(system), system.hub.inbox != [],
    become(hubTakes({ ...system, hub: { ...system.hub, inbox: system.hub.inbox.tail() } },
      system.hub.inbox.head())),
  }

  action producerHandles = {
    nondet who = Names.filter(k => system.producers.get(k).inbox != []).oneOf()
    val producer = system.producers.get(who)
    all {
      producer.inbox != [],
      become(producerTakes({
        ...system, producers: system.producers.set(who, { ...producer, inbox: producer.inbox.tail() }),
      }, who, producer.inbox.head())),
    }
  }

  action joinOf(who: str): bool = all {
    not(who.in(system.s.joined)),
    become(joinNext(system, who)),
  }
  action producerJoins = any {
    joinOf("a"), all { "a".in(system.s.joined), joinOf("b") }, all { "b".in(system.s.joined), joinOf("c") },
  }

  action producerGives = {
    nondet who = presentOf(system).oneOf()
    val element = contract::nextOf(system.s, who)
    val producer = system.producers.get(who)
    all {
      producer.pulled, system.s.given.length() < MaxGiven,
      become(giveNext(system, who, element)),
    }
  }

  action producerEnds = {
    nondet who = presentOf(system).oneOf()
    nondet name = Set("producerCompletes", "producerFails").oneOf()
    become(endNext(system, name, who))
  }

  action consumerAsks = {
    nondet count = Set(1, 2).oneOf()
    all {
      hubRunsOf(system), system.s.wanted + count <= MaxWanted,
      become(askNext(system, count)),
    }
  }

  action hubEnds = all {
    hubRunsOf(system),
    become(stopHubStage({ ...system, s: contract::close(contract::leave(system.s)) })),
  }

  action drainIsCalled = all {
    not(system.s.drainCalled),
    become(tellHub({ ...system, s: contract::callDrain(system.s) }, Drain)),
  }

  action step = any {
    hubStarts, hubHandles, producerHandles, producerJoins, producerGives, consumerAsks,
    any { producerEnds, any { drainIsCalled, hubEnds } },
  }

  invariant contractKept = contract::contractHolds(seen, quietOf(system))
  val invariant = and { contractKept, keepsNoLeaverOf(system), demandIsAccountedOf(system) }
}
