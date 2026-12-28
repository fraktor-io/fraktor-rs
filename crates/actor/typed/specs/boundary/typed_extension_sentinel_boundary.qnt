// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// A caller that asks for a typed extension while another one creates it, on a host that may answer
// `Some(usize::MAX)` when it is asked for the calling context (#2456).
//
// That number names no context. A caller without a name may be the creator itself, and a creator
// without a name may be the caller. So the caller waits for the creation only when both have a
// name, and is told that the creation is in progress otherwise. A registry that takes the number
// for a name sees two different names, and lets the caller wait for what may be its own creation.
//
// | spec | Rust |
// |---|---|
// | `namedCreates`, `unnamedCreates` | `ActorSystem::register_extension`, whose factory is held |
// | `namedRegisters`, `unnamedRegisters` | `ActorSystem::register_extension` on another thread |
// | `namedLooksUp`, `unnamedLooksUp` | `ActorSystem::extension` on another thread |
// | `creationEnds` | the factory returns |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the creation is in flight
// between any two other steps. A factory that fails, and the call back of the factory on its own
// thread, do not depend on the number, and are in `typed_extensions_contract.qnt`.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:83-140
// spec: no counterpart.
// Differences: Pekko awaits the latch of the creation on every thread, and this host may give no
// name to tell the creator by (docs/pekko-differences/2598-typed-extension-reentry.yaml).
module typed_extension_sentinel_rules {
  // What the creator or the other caller has.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:132-139
  type Call = NotAsked | Creating | Waiting | InProgress | Got

  // `creations` counts the calls of the factory.
  // fraktor-added: one record for the two callers and their names.
  type Contract = { creatorNamed: bool, callerNamed: bool, creator: Call, caller: Call, creations: int }

  // fraktor-added: the wait has an end only when the caller is certainly not the creator.
  pure def onlyNamedWait(c: Contract): bool =
    c.caller == Waiting implies c.creatorNamed and c.callerNamed and c.creator == Creating

  // fraktor-added: two named callers behave as in Pekko.
  pure def onlyUnnamedAreTurnedAway(c: Contract): bool =
    c.caller == InProgress implies not(c.creatorNamed and c.callerNamed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:96-111
  pure def createdOnce(c: Contract): bool = and {
    c.creations <= 1,
    c.caller == Got implies c.creator == Got,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:94-140
  pure def contractHolds(c: Contract): bool =
    and { onlyNamedWait(c), onlyUnnamedAreTurnedAway(c), createdOnce(c) }
}

module typed_extension_sentinel_boundary {
  import typed_extension_sentinel_rules.*

  // fraktor-added: the state of the contract, which the replay compares.
  type State = { creatorNamed: bool, callerNamed: bool, creator: Call, caller: Call, creations: int }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:88-92
  pure val initial: State =
    { creatorNamed: false, callerNamed: false, creator: NotAsked, caller: NotAsked, creations: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:95-104
  pure def created(s: State, named: bool): State =
    { ...s, creatorNamed: named, creator: Creating, creations: s.creations + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:132-139
  pure def asked(s: State, named: bool): State = {
    val answer = if (s.creator == Got) Got else if (s.creatorNamed and named) Waiting else InProgress
    { ...s, callerNamed: named, caller: answer }
  }

  // A caller that was turned away may ask again.
  // fraktor-added: Pekko turns nobody away.
  pure def mayAsk(s: State): bool = and {
    s.creator != NotAsked,
    s.caller == NotAsked or (s.caller == InProgress and s.creator == Got),
  }

  // The number taken for a name differs from the name of the creator.
  // fraktor-added: what a registry did before #2456.
  pure def waitsForItself(s: State): State = { ...s, callerNamed: not(s.creatorNamed), caller: Waiting }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:88-92
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:94-104
  action namedCreates: bool = all { state.creator == NotAsked, state' = created(state, true) }

  // fraktor-added: the host answers `Some(usize::MAX)` to the creator.
  action unnamedCreates: bool = all { state.creator == NotAsked, state' = created(state, false) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:88-92
  action namedRegisters: bool = all { mayAsk(state), state' = asked(state, true) }

  // fraktor-added: the host answers `Some(usize::MAX)` to the caller.
  action unnamedRegisters: bool = all { mayAsk(state), state' = asked(state, false) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:83-86
  action namedLooksUp: bool = all { mayAsk(state), state' = asked(state, true) }

  // fraktor-added: the host answers `Some(usize::MAX)` to the caller.
  action unnamedLooksUp: bool = all { mayAsk(state), state' = asked(state, false) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:107-120
  action creationEnds: bool = all {
    state.creator == Creating,
    state' = { ...state, creator: Got, caller: if (state.caller == Waiting) Got else state.caller },
  }

  // fraktor-added: both have the extension, and nothing is left to do.
  action rest: bool = all { state.creator == Got, state.caller == Got, state' = state }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    namedCreates, unnamedCreates, namedRegisters, unnamedRegisters, namedLooksUp, unnamedLooksUp, creationEnds, rest,
  }

  // fraktor-added: negative control, a registration beside a caller without a name waits.
  action mutantRegistrationWaits: bool = all {
    state.creator == Creating,
    state.caller == NotAsked,
    state' = waitsForItself(state),
  }

  // fraktor-added: negative control, a lookup beside a caller without a name waits.
  action mutantLookupWaits: bool = all {
    state.creator == Creating,
    state.caller == NotAsked,
    state' = waitsForItself(state),
  }

  // fraktor-added: the walks of `mutantRegistrationWaits`.
  action mutantStepRegistrationWaits: bool = any { step, mutantRegistrationWaits }

  // fraktor-added: the walks of `mutantLookupWaits`.
  action mutantStepLookupWaits: bool = any { step, mutantLookupWaits }

  // fraktor-added: every rule of the contract.
  val invariant: bool = contractHolds(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ExtensionsImpl.scala:132-139
  run namedCallerWaitsTest = init
    .then(namedCreates).then(namedRegisters).expect(state.caller == Waiting and invariant)
    .then(creationEnds).expect(state.caller == Got and state.creations == 1 and invariant)
    .then(rest).expect(invariant)

  // fraktor-added: the caller has no name.
  run unnamedCallerIsTurnedAwayTest = init
    .then(namedCreates).then(unnamedRegisters).expect(state.caller == InProgress and invariant)
    .then(creationEnds).expect(state.caller == InProgress and invariant)
    .then(unnamedLooksUp).expect(state.caller == Got and state.creations == 1 and invariant)

  // fraktor-added: the creator has no name.
  run unnamedCreatorTurnsCallersAwayTest = init
    .then(unnamedCreates).then(namedLooksUp).expect(state.caller == InProgress and invariant)
    .then(creationEnds).then(namedRegisters).expect(state.caller == Got and invariant)

  // fraktor-added: the negative control breaks the contract for a caller without a name.
  run mutantRegistrationWaitsTest = init
    .then(namedCreates).then(mutantRegistrationWaits).expect(not(onlyNamedWait(state)))

  // fraktor-added: the negative control breaks the contract for a creator without a name.
  run mutantLookupWaitsTest = init
    .then(unnamedCreates).then(mutantLookupWaits).expect(not(onlyNamedWait(state)))
}
