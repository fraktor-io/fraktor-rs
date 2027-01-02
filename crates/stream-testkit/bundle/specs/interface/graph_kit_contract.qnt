// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What a test sees of a graph that it runs event by event in a `GraphInterpreterSpecKit` (#1267).
//
// The graph is `source ~> relay ~> relay ~> sink`. The source is a probe or a list of elements, the relays pass
// everything on, and the sink is a probe. The test pulls, pushes, ends and cancels at the ports, and then runs one
// event or all of them.
//
// A signal has three connections to pass, and a number says how many of them it still has before it. The elements are
// numbered in their order. An event that the interpreter chases passes its connection inside the event before it, so
// one event can pass up to 17 connections.
//
// An element and the completion behind it share their connection until the element has moved on. Then the completion
// goes back into the queue, behind what the element has caused. So without a chase the three hops of each come in
// this order: element, element, completion, element, completion, completion.
//
// The log of Pekko is a `Set`. The contract names the events in the order in which the probes add them. A test that
// sends a signal while another one is on its way is not part of the model.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:241-376, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:491-580, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:645-741, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:870-935, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IterableSource.scala:48-75, stream/src/main/scala/org/apache/pekko/stream/impl/EmptySource.scala:31-37, stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:413-424
// spec: stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:260-429, stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpec.scala:33-64, stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:289-349, stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ChasingEventsSpec.scala:112-121
// Differences: none.
module graph_kit_contract {
  // fraktor-added: the connections of the graph, from the source over two relays to the sink.
  pure val HOPS: int = 3

  // fraktor-added: the events that the relays log as they start.
  pure val STARTS: int = 2

  // fraktor-added: the most elements that the test pulls from a source probe. It bounds the model.
  pure val MAX_PULLS: int = 3

  // `ByDefault` is the limit of 16, and `Fuzzing` chases nothing and takes the waiting events in any order.
  // `OneMore` and `NoChase` are limits that a test sets itself.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:241
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:730-741
  type Chase = ByDefault | OneMore | NoChase | Fuzzing

  // An upstream probe, or a list with so many elements.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:376-404
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IterableSource.scala:43-78
  type Source = Probe | Listed(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:357-359
  type End = NoEnd | Completion | Failure | Cancellation

  // `pull`, `push` and `close` are the connections that a signal still has before it, and `closing` is what the last
  // one says. The source probe holds a pull when `held`.
  // `starts` and `cleared` count the events that the relays logged as they started, and those that are gone from the
  // log. `ran` and `passed` are the events of the last call and the connections that its signals passed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:241-304
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:366-374
  type State = {
    chase: Chase,
    source: Source,
    started: bool,
    starts: int,
    demand: bool,
    held: bool,
    pull: int,
    push: int,
    close: int,
    closing: End,
    requested: int,
    delivered: int,
    end: End,
    cleared: int,
    ran: int,
    passed: int,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Open({ chase: Chase, source: Source })
    | Init
    | Pull
    | Push
    | Finish({ how: End })
    | Cancel
    | Step
    | StepAll
    | ClearEvents

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // The kit is built, and no stage has started.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:329-344
  pure def fresh(chase: Chase, source: Source): State = {
    chase: chase,
    source: source,
    started: false,
    starts: 0,
    demand: false,
    held: false,
    pull: 0,
    push: 0,
    close: 0,
    closing: NoEnd,
    requested: 0,
    delivered: 0,
    end: NoEnd,
    cleared: 0,
    ran: 0,
    passed: 0,
  }

  // The connections that one event may pass, with those that it chases.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:241
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:499-502
  pure def reach(chase: Chase): int = match chase {
    | ByDefault => 17
    | OneMore => 2
    | NoChase => 1
    | Fuzzing => 1
  }

  // The events that take a signal over so many connections.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:499-569
  pure def eventsFor(chase: Chase, hops: int): int = match chase {
    | ByDefault => if (hops > 0) 1 else 0
    | OneMore => if (hops > 2) 2 else if (hops > 0) 1 else 0
    | NoChase => hops
    | Fuzzing => hops
  }

  // The number of elements that a list has. A probe has no last one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IterableSource.scala:65-75
  pure def sizeOf(source: Source): int = match source {
    | Probe => MAX_PULLS + 1
    | Listed(amount) => amount
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:344
  pure def isSuspended(s: State): bool = s.pull > 0 or s.push > 0 or s.close > 0

  // The events that the log got so far. Only the source probe logs the demand and the cancellation.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:382-383
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:412-414
  pure def logged(s: State): int = {
    pure val requests = if (s.source == Probe) s.requested else 0
    pure val ends = if (s.end == NoEnd or (s.end == Cancellation and s.source != Probe)) 0 else 1
    s.starts + requests + s.delivered + ends
  }

  // Each stage starts in its order. An empty list completes as it starts.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:358-376
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/EmptySource.scala:33
  pure def begun(s: State): State =
    if (s.source == Listed(0)) { ...s, started: true, starts: STARTS, close: HOPS, closing: Completion }
    else { ...s, started: true, starts: STARTS }

  // The pull is at the source. A list answers it, and completes behind its last element at once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:382
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IterableSource.scala:65-75
  pure def atSource(s: State): State = {
    pure val last = s.requested + 1 == sizeOf(s.source)
    {
      ...s,
      pull: 0,
      held: s.source == Probe,
      push: if (s.source == Probe) 0 else HOPS,
      close: if (last) HOPS else 0,
      closing: if (last) Completion else NoEnd,
      requested: s.requested + 1,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:659-660
  pure def pullMoved(s: State): State = if (s.pull == 1) atSource(s) else { ...s, pull: s.pull - 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:655-656
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:412
  pure def elementMoved(s: State): State =
    if (s.push == 1) { ...s, push: 0, demand: false, delivered: s.delivered + 1 } else { ...s, push: s.push - 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:663-686
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:383
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:413-414
  pure def endMoved(s: State): State =
    if (s.close == 1) { ...s, close: 0, end: s.closing } else { ...s, close: s.close - 1 }

  // The signal that the next event moves. A completion waits behind what its element has caused, so it follows the
  // element with one or two connections between them.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:688-691
  pure def oneEvent(s: State): State =
    if (s.pull > 0) pullMoved(s)
    else if (s.push > 0 and s.close - s.push < 2) elementMoved(s)
    else if (s.close > 0) endMoved(s)
    else s

  // Everything that waits has run.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:491-580
  pure def settled(s: State): State = {
    pure val turned = if (s.pull > 0) atSource(s) else s
    pure val arrived = turned.push > 0
    {
      ...turned,
      push: 0,
      close: 0,
      demand: turned.demand and not(arrived),
      delivered: if (arrived) turned.delivered + 1 else turned.delivered,
      end: turned.closing,
    }
  }

  // The connections that the signals pass until nothing waits.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:499-569
  pure def hopsLeft(s: State): int =
    s.pull + s.push + s.close
      + (if (s.pull > 0 and s.source != Probe) HOPS else 0)
      + (if (s.pull > 0 and s.requested + 1 == sizeOf(s.source)) HOPS else 0)

  // The events that take the element of a list to the sink when its pull has `pull` connections before it. Nothing
  // chases an element that a completion follows at once. An event that began with the pull at the source chases the
  // element as far as its limit allows, and one that chased the pull to the source leaves the element to the queue.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:540-569
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:870-893
  pure def eventsForTheAnswer(chase: Chase, pull: int, last: bool): int = match chase {
    | ByDefault => if (last or pull > 1) 1 else 0
    | OneMore => if (last or pull == 2) 2 else 1
    | NoChase => HOPS
    | Fuzzing => HOPS
  }

  // The events that run until nothing waits. Nothing chases an end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:540-569
  pure def eventsLeft(s: State): int = {
    pure val last = s.requested + 1 == sizeOf(s.source)
    pure val answer = if (s.pull > 0 and s.source != Probe) eventsForTheAnswer(s.chase, s.pull, last) else 0
    pure val ends = if (s.pull > 0 and last) HOPS else s.close
    eventsFor(s.chase, s.pull) + eventsFor(s.chase, s.push) + answer + ends
  }

  // The signals of a graph that runs: the demand of the sink is a pull on its way, one that the source probe holds,
  // or an element on its way, and no other signal is on its way with a pull.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:655-694
  pure def signalsAreSound(s: State): bool = and {
    0 <= s.pull, s.pull <= HOPS,
    0 <= s.push, s.push <= HOPS,
    0 <= s.close, s.close <= HOPS,
    s.demand iff (s.pull > 0 or s.held or s.push > 0),
    s.pull > 0 implies not(s.held) and s.push == 0 and s.closing == NoEnd,
    s.held implies s.push == 0,
    not(s.started) implies not(s.demand) and s.closing == NoEnd and s.requested == 0,
  }

  // The end reaches the sink or the source behind all its connections, and nothing follows it. A completion stays
  // behind its element, and shares a connection with it only at the source, unless fuzzing takes it first.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:688-691
  pure def endIsSound(s: State): bool = and {
    if (s.close > 0) s.end == NoEnd and s.closing != NoEnd else s.end == s.closing,
    s.push > 0 and s.closing != NoEnd implies s.closing == Completion and s.close >= s.push,
    s.push > 0 and s.close > 0 and s.chase != Fuzzing implies s.close > s.push or s.push == HOPS,
  }

  // A source answers each pull with one element, and a list completes behind its last one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:382
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IterableSource.scala:65-75
  pure def sourceIsSound(s: State): bool = and {
    0 <= s.delivered,
    s.requested == s.delivered + (if (s.held or s.push > 0) 1 else 0),
    s.requested <= MAX_PULLS,
    s.pull > 0 implies s.requested < MAX_PULLS,
    if (s.source == Probe) s.push > 0 implies s.closing == NoEnd
    else and {
      not(s.held),
      s.requested <= sizeOf(s.source),
      s.closing != Failure,
      s.closing == Completion iff (s.started and s.requested == sizeOf(s.source)),
    },
  }

  // The stages start when the test says so, and the log holds what they and the probes have added since it was
  // cleared.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:358-376
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:366-374
  pure def logIsSound(s: State): bool = and {
    s.starts == (if (s.started) STARTS else 0),
    0 <= s.cleared,
    s.cleared <= logged(s),
  }

  // fraktor-added: the promises that hold between two calls.
  pure def isSound(s: State): bool = and {
    signalsAreSound(s),
    endIsSound(s),
    sourceIsSound(s),
    logIsSound(s),
  }

  // fraktor-added: starts a named run.
  action open(chase: Chase, source: Source): bool = all {
    state' = fresh(chase, source),
    lastAction' = Open({ chase: chase, source: source }),
  }

  // fraktor-added: every state that keeps the promises, so that one step proves that each call keeps them. The states
  // of `open` are among them. Each choice offers only the values that fit the choices before it, because a simulator
  // that guesses the fields one by one tries 20,971,520 states to find these 3,366. `isSound` must refuse none of them.
  action init: bool = {
    nondet chase = Set(ByDefault, OneMore, NoChase, Fuzzing).oneOf()
    nondet source = Set(Probe, Listed(0), Listed(1), Listed(2)).oneOf()
    nondet started = Bool.oneOf()
    nondet delivered = 0.to(3).filter(n => if (started) n <= sizeOf(source) else n == 0).oneOf()
    val asks = started and delivered < MAX_PULLS and delivered < sizeOf(source)
    nondet pull = 0.to(3).filter(n => n > 0 implies asks).oneOf()
    nondet held = Bool.filter(h => h implies asks and source == Probe and pull == 0).oneOf()
    nondet push = 0.to(3).filter(n => n > 0 implies asks and pull == 0 and not(held)).oneOf()
    val requested = if (held or push > 0) delivered + 1 else delivered
    val quiet = started and pull == 0 and push == 0
    nondet closing = Set(NoEnd, Completion, Failure, Cancellation).filter(how =>
      if (started and requested == sizeOf(source)) how == Completion
      else how == NoEnd or (quiet and (source == Probe or how == Cancellation))
    ).oneOf()
    nondet close = 0.to(3).filter(n =>
      if (closing == NoEnd) n == 0
      else push == 0 or n > push or (n == push and (push == HOPS or chase == Fuzzing))
    ).oneOf()
    val built = {
      ...fresh(chase, source),
      started: started,
      starts: if (started) STARTS else 0,
      demand: pull > 0 or held or push > 0,
      held: held,
      pull: pull,
      push: push,
      close: close,
      closing: closing,
      requested: requested,
      delivered: delivered,
      end: if (close > 0) NoEnd else closing,
    }
    nondet cleared = 0.to(9).filter(n => n <= logged(built)).oneOf()
    all {
      isSound({ ...built, cleared: cleared }),
      state' = { ...built, cleared: cleared },
      lastAction' = Open({ chase: chase, source: source }),
    }
  }

  // fraktor-added: the test has done something that runs no event.
  action touch(now: State, name: Action): bool = all {
    state' = { ...now, ran: 0, passed: 0 },
    lastAction' = name,
  }

  // fraktor-added: the test may send a signal, because the graph runs and no other signal is on its way.
  action signal(now: State, name: Action): bool = all {
    state.started,
    state.end == NoEnd,
    not(isSuspended(state)),
    touch(now, name),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:343
  action initialize: bool = all {
    not(state.started),
    touch(begun(state), Init),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:418-420
  action pull: bool = all {
    not(state.demand),
    state.requested < MAX_PULLS,
    signal({ ...state, pull: HOPS, demand: true }, Pull),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:387-389
  action push: bool = all {
    state.held,
    signal({ ...state, push: HOPS, held: false }, Push),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:393-401
  action finish(how: End): bool = all {
    state.source == Probe,
    signal({ ...state, close: HOPS, closing: how }, Finish({ how: how })),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:424-426
  action cancel: bool = signal({ ...state, close: HOPS, closing: Cancellation }, Cancel)

  // fraktor-added: a call ran `ran` events that took the signals over `passed` connections, and left `now`.
  action runsAs(now: State, ran: int, passed: int, name: Action): bool = all {
    state' = { ...now, ran: ran, passed: passed },
    lastAction' = name,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:267
  action stepOne: bool = {
    val events = if (isSuspended(state)) 1 else 0
    runsAs(oneEvent(state), events, events, Step)
  }

  // Fuzzing takes either of the two connections that wait.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:730-741
  action stepFuzzed(moved: State): bool = all {
    state.chase == Fuzzing,
    state.push > 0,
    state.close > state.push,
    runsAs(moved, 1, 1, Step),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:265
  action stepAll: bool = runsAs(settled(state), eventsLeft(state), hopsLeft(state), StepAll)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:374
  action clearEvents: bool = touch({ ...state, cleared: logged(state) }, ClearEvents)

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    initialize,
    pull,
    push,
    finish(Completion),
    finish(Failure),
    cancel,
    stepOne,
    stepFuzzed(elementMoved(state)),
    stepFuzzed(endMoved(state)),
    stepAll,
    clearEvents,
  }

  // fraktor-added: negative control, a kit that is not initialized starts its stages at the first step.
  action mutantStepStarts: bool = runsAs({ ...state, starts: STARTS }, 0, 0, Step)

  // fraktor-added: negative control, `step` runs everything that waits.
  action mutantStepRunsAll: bool = runsAs(settled(state), eventsLeft(state), hopsLeft(state), Step)

  // fraktor-added: negative control, the completion overtakes its element.
  action mutantEndOvertakes: bool = runsAs(endMoved(state), 1, 1, Step)

  // fraktor-added: negative control, the interpreter takes the default chase limit in place of its own.
  action mutantChasesByDefault: bool =
    runsAs(settled(state), eventsLeft({ ...state, chase: ByDefault }), hopsLeft(state), StepAll)

  // fraktor-added: negative control, `step_all` stops after one event.
  action mutantStepAllStops: bool = runsAs(oneEvent(state), 1, 1, StepAll)

  // fraktor-added: negative control, the pull gets lost on its way to the source.
  action mutantLosesThePull: bool = runsAs({ ...state, pull: 0 }, eventsLeft(state), hopsLeft(state), StepAll)

  // fraktor-added: negative control, the source probe does not log the pull.
  action mutantSilentProbe: bool =
    runsAs({ ...settled(state), requested: state.requested }, eventsLeft(state), hopsLeft(state), StepAll)

  // fraktor-added: negative control, the list does not complete behind its last element.
  action mutantListStaysOpen: bool =
    runsAs({ ...settled(state), closing: NoEnd, end: NoEnd }, eventsLeft(state) - HOPS, hopsLeft(state) - HOPS, StepAll)

  // fraktor-added: negative control, `clear_events` leaves the last event in the log.
  action mutantClearKeepsOne: bool = touch({ ...state, cleared: logged(state) - 1 }, ClearEvents)

  // `step` runs at most one event, and `step_all` leaves none behind.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:265-267
  val eachCallRunsItsEvents: bool = and {
    lastAction == Step implies state.ran <= 1,
    lastAction == StepAll implies not(isSuspended(state)),
  }

  // No event passes more connections than the chase limit allows.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:499-502
  val noEventGoesTooFar: bool = and {
    state.passed <= state.ran * 17,
    state.chase == OneMore implies state.passed <= state.ran * 2,
    reach(state.chase) == 1 implies state.passed <= state.ran,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:374
  val clearedLogIsEmpty: bool = lastAction == ClearEvents implies state.cleared == logged(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:265-267
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:366-374
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:358-376
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:655-694
  val invariant: bool = and {
    isSound(state),
    eachCallRunsItsEvents,
    noEventGoesTooFar,
    clearedLogIsEmpty,
  }

  // Nothing runs before the stages start. Then each step moves a signal over one connection, whatever the limit is.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:267
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:499-502
  run stepMovesOneHopTest = open(ByDefault, Probe)
    .then(stepOne).expect(state.ran == 0 and logged(state) == 0 and invariant)
    .then(stepAll).expect(state.ran == 0 and logged(state) == 0 and invariant)
    .then(initialize).expect(logged(state) == STARTS and invariant)
    .then(pull).then(stepOne).then(stepOne).expect(isSuspended(state) and state.requested == 0 and invariant)
    .then(stepOne).expect(state.held and state.requested == 1 and invariant)
    .then(stepOne).expect(state.ran == 0 and invariant)
    .then(push).then(stepOne).then(stepOne).expect(state.delivered == 0 and invariant)
    .then(stepOne).expect(state.delivered == 1 and not(state.demand) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpec.scala:48-64
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:499-569
  run defaultLimitChasesToTheEndTest = open(ByDefault, Probe)
    .then(initialize).then(pull).then(stepAll).expect(state.ran == 1 and state.held and invariant)
    .then(push).then(stepAll).expect(state.ran == 1 and state.delivered == 1 and invariant)
    .then(pull).then(stepOne).then(stepAll).expect(state.ran == 1 and state.requested == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:870-882
  run limitOfOneChasesOneHopTest = open(OneMore, Probe)
    .then(initialize).then(pull).then(stepAll).expect(state.ran == 2 and invariant)
    .then(push).then(stepAll).expect(state.ran == 2 and state.delivered == 1 and invariant)
    .then(pull).then(stepOne).then(stepAll).expect(state.ran == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:870-882
  run limitOfZeroChasesNothingTest = open(NoChase, Probe)
    .then(initialize).then(pull).then(stepAll).expect(state.ran == 3 and invariant)
    .then(push).then(stepAll).expect(state.ran == 3 and state.delivered == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:241
  run fuzzingChasesNothingTest = open(Fuzzing, Probe)
    .then(initialize).then(pull).then(stepAll).expect(state.ran == 3 and invariant)
    .then(push).then(stepOne).then(stepAll).expect(state.ran == 2 and state.delivered == 1 and invariant)
    .then(finish(Completion)).then(stepAll).expect(state.ran == 3 and state.end == Completion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:366-374
  run clearedEventsDoNotComeBackTest = open(ByDefault, Probe)
    .then(initialize).then(clearEvents).expect(state.cleared == STARTS and invariant)
    .then(pull).then(stepAll).then(push).then(stepAll).expect(logged(state) - state.cleared == 2 and invariant)
    .then(clearEvents).then(clearEvents).expect(logged(state) == state.cleared and invariant)
    .then(finish(Failure)).then(stepAll).expect(logged(state) - state.cleared == 1 and invariant)

  // The end of the source passes each connection in an event of its own, also with a pull that nobody has answered.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:393-403
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:663-686
  run endsAreNotChasedTest = open(ByDefault, Probe)
    .then(initialize).then(pull).then(stepAll)
    .then(finish(Failure)).then(stepOne).then(stepOne).expect(state.end == NoEnd and isSuspended(state) and invariant)
    .then(stepOne).expect(state.end == Failure and not(isSuspended(state)) and invariant)
    .then(stepAll).expect(state.ran == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:383
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:424-428
  run theProbeLogsTheCancellationTest = open(OneMore, Probe)
    .then(initialize).then(pull).then(stepAll)
    .then(cancel).then(stepOne).then(stepAll).expect(state.ran == 2 and state.end == Cancellation and invariant)
    .then(clearEvents).expect(state.cleared == STARTS + 2 and invariant)

  // The element arrives with the fourth event behind the pull, before the completion has passed the second connection.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:688-691
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterPortsSpec.scala:289-349
  run theCompletionWaitsBehindItsElementTest = open(NoChase, Listed(1))
    .then(initialize).then(pull).then(stepOne).then(stepOne).then(stepOne)
    .expect(state.push == HOPS and state.close == HOPS and invariant)
    .then(stepOne).then(stepOne).then(stepOne).expect(state.push == 1 and state.close == 2 and invariant)
    .then(stepOne).expect(state.delivered == 1 and state.close == 2 and invariant)
    .then(stepOne).expect(state.end == NoEnd and isSuspended(state) and invariant)
    .then(stepOne).expect(state.end == Completion and not(isSuspended(state)) and invariant)

  // A step never chases, and the events that are left then do.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:502
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:688-691
  run theRestChasesBehindASingleStepTest = open(OneMore, Listed(1))
    .then(initialize).then(pull).then(stepOne).then(stepOne).then(stepOne).then(stepOne)
    .expect(state.push == 2 and state.close == HOPS and invariant)
    .then(stepAll).expect(state.ran == 4 and state.delivered == 1 and state.end == Completion and invariant)

  // Without a chase the element and the completion take three events each.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/IterableSource.scala:65-75
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:688-691
  run aListCompletesBehindItsLastElementTest = open(NoChase, Listed(2))
    .then(initialize).then(pull).then(stepAll).expect(state.ran == 6 and state.delivered == 1 and invariant)
    .then(pull).then(stepAll).expect(state.ran == 9 and state.delivered == 2 and state.end == Completion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ChasingEventsSpec.scala:112-121
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:540-569
  run aPullThatTurnsIsNotChasedTest = open(ByDefault, Listed(2))
    .then(initialize).then(pull).then(stepAll).expect(state.ran == 2 and state.delivered == 1 and invariant)
    .then(pull).then(stepAll).expect(state.ran == 5 and state.end == Completion and invariant)

  // A pull that leaves the queue at the source chases the element.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:540-569
  run aPullAtTheSourceChasesTheElementTest = open(OneMore, Listed(2))
    .then(initialize).then(pull).then(stepAll).expect(state.ran == 3 and state.delivered == 1 and invariant)
    .then(pull).then(stepOne).then(stepOne).then(stepAll).expect(state.ran == 6 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Source.scala:413-416
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/EmptySource.scala:33
  run anEmptyListCompletesAtItsStartTest = open(Fuzzing, Listed(0))
    .then(initialize).expect(isSuspended(state) and invariant)
    .then(stepOne).then(stepAll).expect(state.ran == 2 and state.end == Completion and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-testkit/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpecKit.scala:424-428
  run aListLogsNoCancellationTest = open(ByDefault, Listed(1))
    .then(initialize).then(cancel).then(stepAll)
    .expect(state.ran == 3 and state.end == Cancellation and logged(state) == STARTS and invariant)

  // Whichever event fuzzing takes first, the same events run and the graph ends alike. No replay can choose them.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:730-741
  run fuzzingTakesEitherEventTest = open(Fuzzing, Listed(1))
    .then(initialize).then(pull).then(stepOne).then(stepOne).then(stepOne).then(stepOne)
    .then(any { stepFuzzed(elementMoved(state)), stepFuzzed(endMoved(state)) }).expect(invariant)
    .then(stepAll).expect(state.ran == 4 and state.delivered == 1 and state.end == Completion and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantStepStartsTest = open(ByDefault, Probe)
    .then(mutantStepStarts).expect(not(logIsSound(state)) and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantStepRunsAllTest = open(NoChase, Probe)
    .then(initialize).then(pull).then(mutantStepRunsAll).expect(not(eachCallRunsItsEvents) and not(invariant))

  // fraktor-added: the negative control breaks the invariant. This is the order of a queue that gets the completion
  // before the element has run.
  run mutantEndOvertakesTest = open(NoChase, Listed(1))
    .then(initialize).then(pull).then(stepOne).then(stepOne).then(stepOne).then(stepOne)
    .then(mutantEndOvertakes).then(stepOne).then(mutantEndOvertakes).expect(not(endIsSound(state)) and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantIgnoresTheLimitTest = open(OneMore, Probe)
    .then(initialize).then(pull).then(mutantChasesByDefault).expect(not(noEventGoesTooFar) and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantFuzzingChasesTest = open(Fuzzing, Probe)
    .then(initialize).then(pull).then(mutantChasesByDefault).expect(not(noEventGoesTooFar) and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantStepAllStopsTest = open(NoChase, Probe)
    .then(initialize).then(pull).then(mutantStepAllStops).expect(not(eachCallRunsItsEvents) and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantLosesThePullTest = open(ByDefault, Probe)
    .then(initialize).then(pull).then(mutantLosesThePull).expect(not(signalsAreSound(state)) and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantSilentProbeTest = open(ByDefault, Probe)
    .then(initialize).then(pull).then(mutantSilentProbe).expect(not(sourceIsSound(state)) and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantListStaysOpenTest = open(ByDefault, Listed(1))
    .then(initialize).then(pull).then(mutantListStaysOpen).expect(not(sourceIsSound(state)) and not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantClearKeepsOneTest = open(ByDefault, Probe)
    .then(initialize).then(mutantClearKeepsOne).expect(not(clearedLogIsEmpty) and not(invariant))
}
