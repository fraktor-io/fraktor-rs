// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The resolver of typed actor references: which text a reference is written as, and which reference
// a text is read as. The provider of the actor references of the system decides both.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/ActorRefResolver.scala:57-93, actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:629-664, remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:588-615, actor/src/main/scala/org/apache/pekko/actor/ActorPath.scala:415-436
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/ActorRefResolverSpec.scala:29-60, cluster-typed/src/test/scala/org/apache/pekko/cluster/typed/ActorRefIgnoreSerializationSpec.scala:59-126
// Differences: none.
//
// Left out: the cache of the remote provider, whose contract is
// `remote_actor_ref_provider_contract.qnt`.
module typed_actor_ref_resolver_contract {
  // fraktor-added: the references that a run writes.
  pure val REFERENCES: Set[Source] = Set(OwnActor, Ignored, ActorOfAnotherHost, ActorOfAnotherSystem, CelllessOfAnotherSystem)

  // fraktor-added: the texts that a run reads.
  pure val TEXTS: Set[Text] =
    Set(OwnPath(NoUid), OwnPath(CurrentUid), OwnPath(FormerUid), IgnorePath, PathOfAnotherHost, PathOfAnotherSystem, NoPath)

  // The provider of the system: the local one, or one that is reached at a host.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:768
  type Provider = NotStarted | Local | Hosted

  // The references that are written. One without a cell does not know its system.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/ActorRefResolver.scala:66-83
  type Source = OwnActor | Ignored | ActorOfAnotherHost | ActorOfAnotherSystem | CelllessOfAnotherSystem

  // The uid at the end of a path: none, that of the running actor, or that of one that ran before under the name.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorPath.scala:426-436
  type Uid = NoUid | CurrentUid | FormerUid

  // A path of another system has no host, so it names no place outside the process.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:588-614
  type Text = OwnPath(Uid) | IgnorePath | PathOfAnotherHost | PathOfAnotherSystem | NoPath

  // What a reference is written as: with the default address of the provider, with the address without
  // a host of the root path, or as its path stands.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorPath.scala:415-436
  type Form = DefaultAddress | RootAddress | Untouched | Refused

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:629-664
  type Reference = Ignore | Running | Remote | EmptyLocal | DeadLetters

  // fraktor-added: the last call. The rules below speak about it.
  type Call = NoCall | Write(Source) | Resolve(Text)

  // fraktor-added: what the last call gave back.
  type Answer = NoAnswer | WrittenAs(Form) | ReadAs(Reference)

  // fraktor-added: one record for what a caller and the log can see.
  type State = {
    provider: Provider,
    // The actor ran before under the same name.
    replaced: bool,
    call: Call,
    answer: Answer,
    // The last call logged a debug line about a text that leads to no actor.
    logged: bool,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: before the system starts.
  pure val initial: State = { provider: NotStarted, replaced: false, call: NoCall, answer: NoAnswer, logged: false }

  // A path with a host and the path of the ignore reference stay as they are.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/ActorRefResolver.scala:61-84
  pure def formOf(source: Source): Form = match source {
    | OwnActor => DefaultAddress
    | Ignored => Untouched
    | ActorOfAnotherHost => Untouched
    | ActorOfAnotherSystem => Refused
    | CelllessOfAnotherSystem => DefaultAddress
  }

  // The local provider knows its own address alone, so it takes the ignore reference for an unknown path.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:629-634
  pure def referenceOf(provider: Provider, text: Text): Reference = match text {
    | OwnPath(uid) => if (uid == FormerUid) EmptyLocal else Running
    | IgnorePath => if (provider == Hosted) Ignore else DeadLetters
    | PathOfAnotherHost => if (provider == Hosted) Remote else DeadLetters
    | PathOfAnotherSystem => if (provider == Hosted) EmptyLocal else DeadLetters
    | NoPath => DeadLetters
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:632-633
  pure def isLogged(provider: Provider, text: Text): bool = match text {
    | OwnPath(uid) => uid == FormerUid
    | NoPath => true
    | _ => provider == Local
  }

  // fraktor-added: a write logs nothing.
  pure def written(s: State, source: Source): State =
    { ...s, call: Write(source), answer: WrittenAs(formOf(source)), logged: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/ActorRefResolver.scala:86-92
  pure def read(s: State, text: Text): State = {
    ...s,
    call: Resolve(text),
    answer: ReadAs(referenceOf(s.provider, text)),
    logged: isLogged(s.provider, text),
  }

  // fraktor-added: nothing runs yet.
  action init: bool = state' = initial

  // fraktor-added: a system with the provider `provider`.
  action startWith(provider: Provider): bool = all { state.provider == NotStarted, state' = { ...initial, provider: provider } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:620-627
  action startLocal: bool = startWith(Local)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:235-283
  action startHosted: bool = startWith(Hosted)

  // The actor stops, and another one starts under its name.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:650-663
  action replaceActor: bool = all {
    state.provider != NotStarted,
    not(state.replaced),
    state' = { ...state, replaced: true, call: NoCall, answer: NoAnswer, logged: false },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/ActorRefResolver.scala:61-84
  action write: bool = {
    nondet source = oneOf(REFERENCES)
    all { state.provider != NotStarted, state' = written(state, source) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/ActorRefResolver.scala:86-92
  action resolve: bool = {
    nondet text = oneOf(TEXTS)
    all { state.provider != NotStarted, text == OwnPath(FormerUid) implies state.replaced, state' = read(state, text) }
  }

  // fraktor-added: one text, so that a scenario does not depend on a choice.
  action resolveThis(text: Text): bool = all { state.provider != NotStarted, state' = read(state, text) }

  // fraktor-added: one reference, so that a scenario does not depend on a choice.
  action writeThis(source: Source): bool = all { state.provider != NotStarted, state' = written(state, source) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { startLocal, startHosted, replaceActor, write, resolve }

  // fraktor-added: negative control, a resolver that does not ask the provider about the ignore reference.
  action mutantIgnoreIsDeadLetters: bool = all {
    state.provider == Hosted,
    state' = { ...read(state, IgnorePath), answer: ReadAs(DeadLetters) },
  }

  // fraktor-added: next-state relation with `mutantIgnoreIsDeadLetters`.
  action mutantStepIgnoreIsDeadLetters: bool = any { startHosted, mutantIgnoreIsDeadLetters }

  // fraktor-added: negative control, a resolver that compares the address itself.
  action mutantOtherHostIsDeadLetters: bool = all {
    state.provider == Hosted,
    state' = { ...read(state, PathOfAnotherHost), answer: ReadAs(DeadLetters) },
  }

  // fraktor-added: next-state relation with `mutantOtherHostIsDeadLetters`.
  action mutantStepOtherHostIsDeadLetters: bool = any { startHosted, mutantOtherHostIsDeadLetters }

  // fraktor-added: negative control, a stale uid that loses its path.
  action mutantFormerActorIsDeadLetters: bool = all {
    state.provider == Hosted,
    state.replaced,
    state' = { ...read(state, OwnPath(FormerUid)), answer: ReadAs(DeadLetters) },
  }

  // fraktor-added: next-state relation with `mutantFormerActorIsDeadLetters`.
  action mutantStepFormerActorIsDeadLetters: bool = any { startHosted, replaceActor, mutantFormerActorIsDeadLetters }

  // fraktor-added: negative control, a text without a path that nobody logs.
  action mutantInvalidPathIsSilent: bool = all {
    state.provider == Hosted,
    state' = { ...read(state, NoPath), logged: false },
  }

  // fraktor-added: next-state relation with `mutantInvalidPathIsSilent`.
  action mutantStepInvalidPathIsSilent: bool = any { startHosted, mutantInvalidPathIsSilent }

  // fraktor-added: negative control, an ignore reference that gets the address of the system.
  action mutantIgnoreIsReaddressed: bool = all {
    state.provider == Hosted,
    state' = { ...written(state, Ignored), answer: WrittenAs(DefaultAddress) },
  }

  // fraktor-added: next-state relation with `mutantIgnoreIsReaddressed`.
  action mutantStepIgnoreIsReaddressed: bool = any { startHosted, mutantIgnoreIsReaddressed }

  // fraktor-added: negative control, a reference that no other system can answer.
  action mutantHostIsLost: bool = all {
    state.provider == Hosted,
    state' = { ...written(state, OwnActor), answer: WrittenAs(RootAddress) },
  }

  // fraktor-added: next-state relation with `mutantHostIsLost`.
  action mutantStepHostIsLost: bool = any { startHosted, mutantHostIsLost }

  // fraktor-added: negative control, a reference that gets the address of the wrong system.
  action mutantForeignCellIsWritten: bool = all {
    state.provider == Hosted,
    state' = { ...written(state, ActorOfAnotherSystem), answer: WrittenAs(DefaultAddress) },
  }

  // fraktor-added: next-state relation with `mutantForeignCellIsWritten`.
  action mutantStepForeignCellIsWritten: bool = any { startHosted, mutantForeignCellIsWritten }

  // The ignore reference keeps its path on the way out, and comes back as itself.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-typed/src/test/scala/org/apache/pekko/cluster/typed/ActorRefIgnoreSerializationSpec.scala:61-75
  val ignoreStaysItself: bool = and {
    state.call == Write(Ignored) implies state.answer == WrittenAs(Untouched),
    state.call == Resolve(IgnorePath) and state.provider == Hosted implies state.answer == ReadAs(Ignore),
  }

  // Only the system of an actor writes its reference, and with an address that others can use.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/ActorRefResolverSpec.scala:29-60
  val writtenBySystemOfActor: bool = match state.call {
    | Write(source) => and {
        state.answer != WrittenAs(RootAddress),
        source == ActorOfAnotherSystem iff state.answer == WrittenAs(Refused),
      }
    | _ => true
  }

  // A path of this system never leads to dead letters, whether its actor runs or not.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:650-664
  val ownPathStandsForItself: bool = match state.call {
    | Resolve(text) => match text {
        | OwnPath(uid) => state.answer.in(Set(ReadAs(Running), ReadAs(EmptyLocal)))
        | _ => true
      }
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:592-606
  val anotherHostIsRemote: bool =
    state.call == Resolve(PathOfAnotherHost) and state.provider == Hosted implies state.answer == ReadAs(Remote)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:629-634
  val deadLettersAreLogged: bool = state.answer == ReadAs(DeadLetters) implies state.logged

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    ignoreStaysItself, writtenBySystemOfActor, ownPathStandsForItself, anotherHostIsRemote, deadLettersAreLogged,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f cluster-typed/src/test/scala/org/apache/pekko/cluster/typed/ActorRefIgnoreSerializationSpec.scala:61-75
  run ignoreGoesBetweenSystemsTest = init.then(startHosted)
    .then(writeThis(Ignored)).expect(state.answer == WrittenAs(Untouched) and invariant)
    .then(resolveThis(IgnorePath)).expect(state.answer == ReadAs(Ignore) and not(state.logged) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/ActorRefResolverSpec.scala:30-56
  run otherSystemIsRefusedTest = init.then(startLocal)
    .then(writeThis(OwnActor)).expect(state.answer == WrittenAs(DefaultAddress) and invariant)
    .then(writeThis(ActorOfAnotherSystem)).expect(state.answer == WrittenAs(Refused) and invariant)
    .then(writeThis(CelllessOfAnotherSystem)).expect(state.answer == WrittenAs(DefaultAddress) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:629-634
  run localProviderKnowsNoOtherAddressTest = init.then(startLocal)
    .then(resolveThis(IgnorePath)).expect(state.answer == ReadAs(DeadLetters) and state.logged and invariant)
    .then(resolveThis(PathOfAnotherHost)).expect(state.answer == ReadAs(DeadLetters) and state.logged and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:650-663
  run formerActorKeepsItsPathTest = init.then(startLocal).then(replaceActor)
    .then(resolveThis(OwnPath(FormerUid))).expect(state.answer == ReadAs(EmptyLocal) and state.logged and invariant)
    .then(resolveThis(OwnPath(CurrentUid))).expect(state.answer == ReadAs(Running) and not(state.logged) and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantIgnoreIsDeadLettersTest = init.then(startHosted).then(mutantIgnoreIsDeadLetters).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantOtherHostIsDeadLettersTest = init.then(startHosted).then(mutantOtherHostIsDeadLetters).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantFormerActorIsDeadLettersTest = init.then(startHosted).then(replaceActor).then(mutantFormerActorIsDeadLetters).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantInvalidPathIsSilentTest = init.then(startHosted).then(mutantInvalidPathIsSilent).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantIgnoreIsReaddressedTest = init.then(startHosted).then(mutantIgnoreIsReaddressed).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantHostIsLostTest = init.then(startHosted).then(mutantHostIsLost).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantForeignCellIsWrittenTest = init.then(startHosted).then(mutantForeignCellIsWritten).expect(not(invariant))
}
