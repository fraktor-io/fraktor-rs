// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Who may read a materialized value while the `Clone` of its user runs, on a host that proves its contexts and on one
// that only names them (#3925).
//
// Scope: `FlowMonitor.state`, the value of a queue pull, and the value of a sink, which all read through one cell
// (`CloneCell`). One context clones the element. Its `Clone` reads the same handle again, or another context reads it.
// On the host without a proof (`ExecutionHost::unique_context_id` is `None`) every context has the same name
// (`ExecutionHost::context_id`), as Thread Mode has on both cores of an RP2040.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:182-187, stream/src/main/scala/org/apache/pekko/stream/impl/Sinks.scala:365-374
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FlowMonitorSpec.scala:61-68, stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/QueueSinkSpec.scala:40-47
// Differences: Pekko hands every reader the same reference, so nothing of the user runs and nobody waits. In Rust a
// reader gets a clone, and an element need only be `Send`, so two contexts may not have it at the same time. A nested
// read is let in only with a proof that it comes from the context that has the element. Without one it waits for itself
// (docs/pekko-differences: 1767-no-std-reentry).
//
// Left out: what else a running `Clone` can ask of a sink's value, a take, and a `Clone` that panics, all of which
// `sink_value_clone_boundary.qnt` has.
module clone_host_rules {
  // fraktor-added: what the host says of its contexts. `Proves` tells each one apart. `Names` calls them all the same.
  type Host = Proves | Names

  // fraktor-added: who reads while the `Clone` runs: that `Clone` itself, or another context.
  type Asker = Inside | Outside

  // fraktor-added: what a read has got: nothing yet, a running `Clone`, the element, or a wait.
  type Answer = NotAsked | Clones | Element | Waits

  // fraktor-added: one flag for each broken promise, so that the last state still shows it.
  type Contract = { shared: bool, provenWaited: bool }

  // fraktor-added: nothing has happened.
  pure val KEPT: Contract = { shared: false, provenWaited: false }

  // A read that begins while the first context has the element. Another one that gets the element shares it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:182-187
  pure def reads(c: Contract, host: Host, asker: Asker, answer: Answer): Contract = {
    shared: c.shared or (asker == Outside and answer == Element),
    provenWaited: c.provenWaited or (host == Proves and asker == Inside and answer == Waits),
  }

  // fraktor-added: the promises: nobody shares an element that need not be `Sync`, and a context that its host proves
  // never waits for itself.
  pure def contractHolds(c: Contract): bool = and { not(c.shared), not(c.provenWaited) }
}

module clone_host_boundary {
  import clone_host_rules.*

  // fraktor-added: the handle that is read.
  type Handle = Monitor | Pull | Sink

  // fraktor-added: what a replay compares: the last answer to the first context, and the one to the other context.
  type Seen = { answer: Answer, other: Answer }

  // fraktor-added: one record for the host, the running `Clone`, the wait of a context for itself, and the contract.
  type State = { host: Host, seen: Seen, cloning: bool, stuck: bool, contract: Contract }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init({ host: Host, handle: Handle })
    | CloneStarts
    | ReadsInside
    | OtherReads
    | CloneReturns
    | Idle

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: a handle whose element is there, and nobody reads it.
  pure def readyOn(host: Host): State =
    { host: host, seen: { answer: NotAsked, other: NotAsked }, cloning: false, stuck: false, contract: KEPT }

  // fraktor-added: a read that finds the element with a context. Only a proof tells that context from another one.
  pure def whileCloning(host: Host, asker: Asker): Answer = if (host == Proves and asker == Inside) Element else Waits

  // fraktor-added: the step to `target`, named `name`.
  action moves(target: State, name: Action): bool = all { state' = target, lastAction' = name }

  // fraktor-added: the handle of a stream that has got its element.
  action starts(host: Host, handle: Handle): bool = moves(readyOn(host), Init({ host: host, handle: handle }))

  // fraktor-added: any host and any handle.
  action init: bool = {
    nondet host = Set(Proves, Names).oneOf()
    nondet handle = Set(Monitor, Pull, Sink).oneOf()
    starts(host, handle)
  }

  // fraktor-added: a context reads the handle, and the `Clone` of the user begins.
  action cloneStarts: bool = all {
    not(state.cloning),
    moves({ ...state, seen: { answer: Clones, other: NotAsked }, cloning: true }, CloneStarts),
  }

  // The running `Clone` reads the same handle.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:182-187
  action readsInside: bool = all {
    state.cloning, not(state.stuck),
    val answer = whileCloning(state.host, Inside)
    moves(
      {
        ...state,
        seen: { ...state.seen, answer: answer },
        stuck: answer == Waits,
        contract: reads(state.contract, state.host, Inside, answer),
      },
      ReadsInside
    ),
  }

  // fraktor-added: another context reads the same handle meanwhile. It has to wait, as the element need not be `Sync`.
  action otherReads: bool = all {
    state.cloning, state.seen.other == NotAsked,
    val answer = whileCloning(state.host, Outside)
    moves(
      {
        ...state,
        seen: { ...state.seen, other: answer },
        contract: reads(state.contract, state.host, Outside, answer),
      },
      OtherReads
    ),
  }

  // fraktor-added: the `Clone` returns, and then the other context gets its own.
  action cloneReturns: bool = all {
    state.cloning, not(state.stuck),
    moves(
      {
        ...state,
        seen: { answer: Element, other: if (state.seen.other == Waits) Element else state.seen.other },
        cloning: false,
      },
      CloneReturns
    ),
  }

  // fraktor-added: terminal stutter once a context waits for itself, so that Apalache reports no deadlock there.
  action idle: bool = all { state.stuck, moves(state, Idle) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { cloneStarts, readsInside, otherReads, cloneReturns, idle }

  // fraktor-added: negative control, a cell that goes by the name lets another context in.
  action mutantNameLetsAnotherIn: bool = all {
    state.cloning, state.host == Names,
    moves(
      {
        ...state,
        seen: { ...state.seen, other: Element },
        contract: reads(state.contract, state.host, Outside, Element),
      },
      OtherReads
    ),
  }

  // fraktor-added: negative control, a cell that does not ask for the proof keeps the running `Clone` out.
  action mutantProofIsIgnored: bool = all {
    state.cloning, state.host == Proves,
    moves(
      {
        ...state,
        seen: { ...state.seen, answer: Waits },
        stuck: true,
        contract: reads(state.contract, state.host, Inside, Waits),
      },
      ReadsInside
    ),
  }

  // fraktor-added: two contexts never have the element at the same time, whatever the host names them.
  val neverShared: bool = not(state.contract.shared)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphStages.scala:182-187
  val provenNeverWaits: bool = not(state.contract.provenWaited)

  // fraktor-added: another context waits only as long as the `Clone` runs.
  val waitEndsWithTheClone: bool = state.seen.other == Waits implies state.cloning

  // fraktor-added: the contract, and what ties the state to it.
  val invariant: bool = and {
    contractHolds(state.contract),
    waitEndsWithTheClone,
    state.stuck implies (state.cloning and state.host == Names),
  }

  // fraktor-added: with a proof the `Clone` reads the monitor again, and another context waits for its end.
  run monitorOnAProvingHostTest = starts(Proves, Monitor)
    .then(cloneStarts).then(readsInside).expect(state.seen.answer == Element and invariant)
    .then(otherReads).expect(state.seen.other == Waits and invariant)
    .then(readsInside).expect(state.seen == { answer: Element, other: Waits } and invariant)
    .then(cloneReturns).expect(state.seen == { answer: Element, other: Element } and invariant)

  // fraktor-added: the same for the value of a queue pull.
  run pullOnAProvingHostTest = starts(Proves, Pull)
    .then(cloneStarts).then(readsInside).expect(state.seen.answer == Element and invariant)
    .then(otherReads).expect(state.seen.other == Waits and invariant)
    .then(readsInside).expect(state.seen == { answer: Element, other: Waits } and invariant)
    .then(cloneReturns).expect(state.seen == { answer: Element, other: Element } and invariant)

  // fraktor-added: the same for the value of a sink.
  run sinkOnAProvingHostTest = starts(Proves, Sink)
    .then(cloneStarts).then(readsInside).expect(state.seen.answer == Element and invariant)
    .then(otherReads).expect(state.seen.other == Waits and invariant)
    .then(readsInside).expect(state.seen == { answer: Element, other: Waits } and invariant)
    .then(cloneReturns).expect(state.seen == { answer: Element, other: Element } and invariant)

  // fraktor-added: a context of the same name does not share the element of the monitor. The price is that a nested read
  // cannot be told from it, and waits for itself.
  run monitorOnANamingHostTest = starts(Names, Monitor)
    .then(cloneStarts).then(otherReads).expect(state.seen.other == Waits and invariant)
    .then(cloneReturns).expect(state.seen == { answer: Element, other: Element } and invariant)
    .then(cloneStarts).then(readsInside).expect(state.seen.answer == Waits and state.stuck and invariant)

  // fraktor-added: the same for the value of a queue pull.
  run pullOnANamingHostTest = starts(Names, Pull)
    .then(cloneStarts).then(otherReads).expect(state.seen.other == Waits and invariant)
    .then(cloneReturns).expect(state.seen == { answer: Element, other: Element } and invariant)
    .then(cloneStarts).then(readsInside).expect(state.seen.answer == Waits and state.stuck and invariant)

  // fraktor-added: the same for the value of a sink.
  run sinkOnANamingHostTest = starts(Names, Sink)
    .then(cloneStarts).then(otherReads).expect(state.seen.other == Waits and invariant)
    .then(cloneReturns).expect(state.seen == { answer: Element, other: Element } and invariant)
    .then(cloneStarts).then(readsInside).expect(state.seen.answer == Waits and state.stuck and invariant)

  // fraktor-added: another context of the same name shares the element of the monitor.
  run mutantNameLetsAnotherIntoAMonitorTest = starts(Names, Monitor)
    .then(cloneStarts).then(mutantNameLetsAnotherIn).expect(not(neverShared) and not(invariant))

  // fraktor-added: the same for the value of a queue pull.
  run mutantNameLetsAnotherIntoAPullTest = starts(Names, Pull)
    .then(cloneStarts).then(mutantNameLetsAnotherIn).expect(not(neverShared) and not(invariant))

  // fraktor-added: a context that its host proves waits for its own read of the monitor.
  run mutantProofIsIgnoredByAMonitorTest = starts(Proves, Monitor)
    .then(cloneStarts).then(mutantProofIsIgnored).expect(not(provenNeverWaits) and not(invariant))

  // fraktor-added: the same for the value of a queue pull.
  run mutantProofIsIgnoredByAPullTest = starts(Proves, Pull)
    .then(cloneStarts).then(mutantProofIsIgnored).expect(not(provenNeverWaits) and not(invariant))
}
