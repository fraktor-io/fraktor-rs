// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The provider of the actor references of a system that is reached over a remote transport: which
// reference a path leads to, what a remote reference does with what it is sent, and how the
// transport starts and ends with the system.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:67-108, remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:162-316, remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:406-407, remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:524-708, remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:710-830, remote/src/main/scala/org/apache/pekko/remote/serialization/ActorRefResolveCache.scala:75-116, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1090-1112
// spec: remote/src/test/scala/org/apache/pekko/remote/artery/RemoteActorRefProviderSpec.scala:32-84
// Differences: none.
//
// The transport is an Artery one, so a reference checks the protocol of its path
// (RemoteActorRefProvider.scala:733-746).
//
// Left out: remote deployment (:421-522), the daemon at `/remote` (:251-261), the watch of a local
// actor by a remote one (:780), and the eviction of an old entry from the cache.
module remote_actor_ref_provider_contract {
  // fraktor-added: the addresses that a path can have.
  pure val ADDRESSES: Set[Address] = Set(SelfLocal, SelfRemote, Peer, PeerWithWrongProtocol, OtherLocal)

  // fraktor-added: the texts that a run resolves.
  pure val TEXTS: Set[Text] = tuples(ADDRESSES, Set(Running, Nobody, Temporary))
    .map(((address, below)) => PathAt({ address: address, below: below }))
    .filter(text => text != PathAt({ address: SelfLocal, below: Temporary }) and text != PathAt({ address: SelfRemote, below: Temporary }))
    .union(Set(IgnorePath, NoPath))

  // The host-less addresses are `<protocol>://<system>`. `SelfRemote` is what the transport listens on.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:681-682
  type Address = SelfLocal | SelfRemote | Peer | PeerWithWrongProtocol | OtherLocal

  // What a path names below its address: an actor that runs, no actor, or a temporary one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ActorRefResolveCache.scala:109-115
  type Below = Running | Nobody | Temporary

  // A text that a caller resolves.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:588-614
  type Text = IgnorePath | NoPath | PathAt({ address: Address, below: Below })

  // The kinds of references that a caller gets.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:524-634
  type Reference = Ignore | Local | RootGuardian | Remote | EmptyLocal | DeadLetters

  // The address that a reference of this system carries at another system.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:654-662
  type External = OwnLocalAddress | TransportAddress | Unreachable

  // fraktor-added: what the last call gave back.
  type Answer = NoAnswer | Resolved(Reference) | Anchored(Reference) | Addressed(External)

  // Who watches: any actor of the system, or the remote watcher for them.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:779-783
  type Watcher = OrdinaryActor | RemoteWatcher

  // What the envelope carries that a transport drops after it took it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:134-152
  type Payload = OrdinaryPayload | WatchPayload | UnwatchPayload | TerminatePayload

  // fraktor-added: the last call of a caller, or what the transport did. The rules below speak about it.
  type Call =
    | NoCall
    | ResolveText(Text)
    | ResolvePath({ address: Address, below: Below })
    | Select(Address)
    | AskExternalAddress(Address)
    | Tell
    | TellWhileTransportFails
    | Watch(Watcher)
    | Unwatch(Watcher)
    | TransportDrops(Payload)

  // Where the last thing went that a remote reference was sent, or that the transport dropped.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:785-813
  type Delivery = NothingSent | OnWire | ToRemoteWatcher | DroppedWithWarning | DroppedSilently | ToDeadLettersWithError
    | ToDeadLetters | WatcherIsTold | SuppressedDeadLetter

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1090-1112
  type System = NotStarted | Up | StartFailed | Stopping | Ended

  // fraktor-added: one record for what a caller, the transport and the log can see.
  type State = {
    system: System,
    // A remote watcher runs: remote features are safe in a cluster, or asked for.
    watches: bool,
    // The transport listens.
    listens: bool,
    // The texts whose references the cache holds.
    kept: Set[Text],
    call: Call,
    answer: Answer,
    // The last call looked at the address: it asked the transport which addresses it listens on.
    asked: bool,
    // The last selection logged "No root guardian at".
    logged: bool,
    delivery: Delivery,
    // The transport was told to shut down.
    shutDown: bool,
    // The shutdown of the transport is over.
    flushed: bool,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1090-1112
  pure val initial: State = {
    system: NotStarted, watches: false, listens: false, kept: Set(), call: NoCall, answer: NoAnswer, asked: false, logged: false,
    delivery: NothingSent, shutDown: false, flushed: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:681-682
  pure def hasAddress(address: Address): bool = address == SelfLocal or address == SelfRemote

  // The first comparison answers for the local address, and only the last one asks the transport.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:681-682
  pure def asksTransport(address: Address): bool = address != SelfLocal

  // A remote reference refuses an address without a host, and a protocol that is not accepted.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:730-746
  pure def makesRemote(address: Address): bool = address != OtherLocal and address != PeerWithWrongProtocol

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:592-610
  pure def referenceAt(address: Address, below: Below): Reference =
    if (hasAddress(address)) { if (below == Running) Local else EmptyLocal }
    else if (makesRemote(address)) Remote
    else EmptyLocal

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:588-615
  pure def referenceOf(text: Text): Reference = match text {
    | IgnorePath => Ignore
    | NoPath => DeadLetters
    | PathAt(path) => referenceAt(path.address, path.below)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:524-541
  pure def anchorAt(address: Address): Reference =
    if (hasAddress(address)) RootGuardian else if (makesRemote(address)) Remote else EmptyLocal

  // The transport names one address of its own for every address with a host and a port.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:654-662
  pure def externalFor(address: Address): External =
    if (hasAddress(address)) OwnLocalAddress
    else if (address == OtherLocal) Unreachable
    else TransportAddress

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ActorRefResolveCache.scala:109-115
  pure def isKept(text: Text): bool = match text {
    | IgnorePath => true
    | NoPath => true
    | PathAt(path) => referenceAt(path.address, path.below) != EmptyLocal and path.below != Temporary
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:589-593
  pure def asksFor(text: Text): bool = match text {
    | IgnorePath => false
    | NoPath => false
    | PathAt(path) => asksTransport(path.address)
  }

  // fraktor-added: a call leaves no trace of the calls before it but the cache.
  pure def called(s: State, call: Call, answer: Answer, asked: bool): State =
    { ...s, call: call, answer: answer, asked: asked, logged: false, delivery: NothingSent }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:573-582
  pure def textResolved(s: State, text: Text): State = {
    ...called(s, ResolveText(text), Resolved(referenceOf(text)), asksFor(text) and not(text.in(s.kept))),
    kept: if (isKept(text)) s.kept.union(Set(text)) else s.kept,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:785-802
  pure def watchDelivery(s: State, watcher: Watcher, dropped: Delivery): Delivery =
    if (not(s.watches)) dropped else if (watcher == RemoteWatcher) OnWire else ToRemoteWatcher

  // The dead letters open the envelope. They tell the watcher of a watch that the actor is gone, and ignore an unwatch.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:664-724
  pure def droppedDelivery(payload: Payload): Delivery = match payload {
    | OrdinaryPayload => ToDeadLetters
    | WatchPayload => WatcherIsTold
    | UnwatchPayload => DroppedSilently
    | TerminatePayload => SuppressedDeadLetter
  }

  // fraktor-added: something was sent to a remote reference.
  pure def sent(s: State, call: Call, delivery: Delivery): State = { ...called(s, call, NoAnswer, false), delivery: delivery }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1090-1095
  action init: bool = state' = initial

  // The transport starts before the watchers do.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:235-283
  action start: bool = {
    nondet watches = oneOf(Bool)
    all { state.system == NotStarted, state' = { ...initial, system: Up, watches: watches, listens: true } }
  }

  // The transport cannot bind. The system is told to end, and its creator gets the error.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1107-1111
  action failToBind: bool = all {
    state.system == NotStarted,
    state' = { ...initial, system: StartFailed },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:573-615
  action resolveText: bool = {
    nondet text = oneOf(TEXTS)
    all { state.system == Up, state' = textResolved(state, text) }
  }

  // A path that is parsed already goes past the cache.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:617-634
  action resolvePath: bool = {
    nondet address = oneOf(ADDRESSES)
    nondet below = oneOf(Set(Running, Nobody))
    all {
      state.system == Up,
      state' = called(state, ResolvePath({ address: address, below: below }), Resolved(referenceAt(address, below)), asksTransport(address)),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:524-541
  action selectAt: bool = {
    nondet address = oneOf(ADDRESSES)
    all {
      state.system == Up,
      state' = {
        ...called(state, Select(address), Anchored(anchorAt(address)), asksTransport(address)),
        logged: anchorAt(address) == EmptyLocal,
      },
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:654-662
  action askExternalAddress: bool = {
    nondet address = oneOf(ADDRESSES)
    all {
      state.system == Up,
      state' = called(state, AskExternalAddress(address), Addressed(externalFor(address)), asksTransport(address)),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:809-813
  action tellRemote: bool = all { state.system == Up, state' = sent(state, Tell, OnWire) }

  // The transport throws. The reference logs the error, and the message is a dead letter.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:766-774
  action tellRemoteWhileTransportFails: bool = all {
    state.system == Up,
    state' = sent(state, TellWhileTransportFails, ToDeadLettersWithError),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:788-795
  action watchRemote: bool = {
    nondet watcher = oneOf(Set(OrdinaryActor, RemoteWatcher))
    all {
      state.system == Up,
      watcher == RemoteWatcher implies state.watches,
      state' = sent(state, Watch(watcher), watchDelivery(state, watcher, DroppedWithWarning)),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:797-802
  action unwatchRemote: bool = {
    nondet watcher = oneOf(Set(OrdinaryActor, RemoteWatcher))
    all {
      state.system == Up,
      watcher == RemoteWatcher implies state.watches,
      state' = sent(state, Unwatch(watcher), watchDelivery(state, watcher, DroppedSilently)),
    }
  }

  // The transport takes an envelope, and drops it later.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:121-152
  action transportDropsEnvelope: bool = {
    nondet payload = oneOf(Set(OrdinaryPayload, WatchPayload, UnwatchPayload, TerminatePayload))
    all { state.system == Up, state' = sent(state, TransportDrops(payload), droppedDelivery(payload)) }
  }

  // The terminator holds the system back until the transport is down.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:81-94
  action terminate: bool = all {
    state.system == Up,
    state' = { ...called(state, NoCall, NoAnswer, false), system: Stopping, shutDown: true },
  }

  // The system ends behind the transport, whether the shutdown worked or not.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:96-106
  action transportEnds: bool = {
    nondet fails = oneOf(Bool)
    all { state.system == Stopping, state' = { ...state, system: Ended, flushed: true } }
  }

  // fraktor-added: a system that runs, so that a scenario does not depend on a choice.
  action startWith(watches: bool): bool = all {
    state.system == NotStarted,
    state' = { ...initial, system: Up, watches: watches, listens: true },
  }

  // fraktor-added: one text, so that a scenario does not depend on a choice.
  action resolveThis(text: Text): bool = all { state.system == Up, state' = textResolved(state, text) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    start, failToBind, resolveText, resolvePath, selectAt, askExternalAddress, tellRemote,
    tellRemoteWhileTransportFails, watchRemote, unwatchRemote, transportDropsEnvelope, terminate,
    transportEnds,
  }

  // fraktor-added: negative control, a cache that keeps the reference of a path without an actor.
  action mutantCachesEmptyLocal: bool = {
    val text = PathAt({ address: SelfRemote, below: Nobody })
    all {
      state.system == Up,
      state' = { ...textResolved(state, text), kept: state.kept.union(Set(text)), asked: not(text.in(state.kept)) },
    }
  }

  // fraktor-added: next-state relation with `mutantCachesEmptyLocal`.
  action mutantCachesEmptyLocalStep: bool = any { start, mutantCachesEmptyLocal }

  // fraktor-added: negative control, a remote reference for a protocol that is not accepted.
  action mutantAcceptsWrongProtocol: bool = all {
    state.system == Up,
    state' = called(state, Select(PeerWithWrongProtocol), Anchored(Remote), true),
  }

  // fraktor-added: next-state relation with `mutantAcceptsWrongProtocol`.
  action mutantAcceptsWrongProtocolStep: bool = any { start, mutantAcceptsWrongProtocol }

  // fraktor-added: negative control, the own remote address leads to a remote reference (#2500).
  action mutantResolvesOwnRemoteAsRemote: bool = all {
    state.system == Up,
    state' = {
      ...textResolved(state, PathAt({ address: SelfRemote, below: Running })),
      answer: Resolved(Remote),
    },
  }

  // fraktor-added: next-state relation with `mutantResolvesOwnRemoteAsRemote`.
  action mutantResolvesOwnRemoteAsRemoteStep: bool = any { start, mutantResolvesOwnRemoteAsRemote }

  // fraktor-added: negative control, the watch of the remote watcher comes back to it and never gets on the wire.
  action mutantInterceptsWatcherOwnWatch: bool = all {
    state.system == Up,
    state.watches,
    state' = sent(state, Watch(RemoteWatcher), ToRemoteWatcher),
  }

  // fraktor-added: next-state relation with `mutantInterceptsWatcherOwnWatch`.
  action mutantInterceptsWatcherOwnWatchStep: bool = any { start, mutantInterceptsWatcherOwnWatch }

  // fraktor-added: negative control, a remote reference that drops what it is told.
  action mutantDropsRemoteTellSilently: bool = all {
    state.system == Up,
    state' = sent(state, Tell, DroppedSilently),
  }

  // fraktor-added: next-state relation with `mutantDropsRemoteTellSilently`.
  action mutantDropsRemoteTellSilentlyStep: bool = any { start, mutantDropsRemoteTellSilently }

  // fraktor-added: negative control, a system that ends while its transport still shuts down.
  action mutantShutdownSkipsTransport: bool = all {
    state.system == Up,
    state' = { ...called(state, NoCall, NoAnswer, false), system: Ended, shutDown: true },
  }

  // fraktor-added: next-state relation with `mutantShutdownSkipsTransport`.
  action mutantShutdownSkipsTransportStep: bool = any { start, mutantShutdownSkipsTransport }

  // fraktor-added: negative control, a system that runs although its transport could not bind.
  action mutantTransportBindFailureStartsSystem: bool = all {
    state.system == NotStarted,
    state' = { ...initial, system: Up },
  }

  // fraktor-added: next-state relation with `mutantTransportBindFailureStartsSystem`.
  action mutantTransportBindFailureStartsSystemStep: bool = any { start, mutantTransportBindFailureStartsSystem }

  // fraktor-added: negative control, a dropped watch that is published like a message, so that its watcher waits for ever.
  action mutantPublishesDroppedWatch: bool = all {
    state.system == Up,
    state' = sent(state, TransportDrops(WatchPayload), ToDeadLetters),
  }

  // fraktor-added: next-state relation with `mutantPublishesDroppedWatch`.
  action mutantPublishesDroppedWatchStep: bool = any { start, mutantPublishesDroppedWatch }

  // A path at an address of this system never leads to a remote reference (#2500).
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:592-593
  val ownAddressIsLocal: bool = match state.call {
    | ResolveText(text) => match text {
        | PathAt(path) => hasAddress(path.address) implies state.answer.in(Set(Resolved(Local), Resolved(EmptyLocal)))
        | IgnorePath => state.answer == Resolved(Ignore)
        | NoPath => state.answer == Resolved(DeadLetters)
      }
    | ResolvePath(path) => hasAddress(path.address) implies state.answer.in(Set(Resolved(Local), Resolved(EmptyLocal)))
    | Select(address) => hasAddress(address) implies state.answer == Anchored(RootGuardian)
    | AskExternalAddress(address) => hasAddress(address) implies state.answer == Addressed(OwnLocalAddress)
    | _ => true
  }

  // Neither a protocol that is not accepted nor an address without a host gets a remote reference.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/RemoteActorRefProviderSpec.scala:76-82
  val refusedAddressIsEmpty: bool = match state.call {
    | ResolveText(text) => match text {
        | PathAt(path) => state.answer == Resolved(Remote) iff path.address == Peer
        | _ => true
      }
    | ResolvePath(path) => state.answer == Resolved(Remote) iff path.address == Peer
    | Select(address) => and {
        state.answer == Anchored(Remote) iff address == Peer,
        state.logged iff state.answer == Anchored(EmptyLocal),
      }
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/RemoteActorRefProviderSpec.scala:45-74
  val cacheKeepsWhatLasts: bool = state.kept.forall(text => match text {
    | PathAt(path) => and {
        path.below != Temporary,
        path.address == Peer or (hasAddress(path.address) and path.below == Running),
      }
    | _ => true
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:788-813
  val nothingIsLostInSilence: bool = match state.call {
    | Tell => state.delivery == OnWire
    | TellWhileTransportFails => state.delivery == ToDeadLettersWithError
    | Watch(watcher) => state.delivery != DroppedSilently and (watcher == RemoteWatcher implies state.delivery == OnWire)
    | Unwatch(watcher) => watcher == RemoteWatcher implies state.delivery == OnWire
    | TransportDrops(payload) => and {
        payload == WatchPayload iff state.delivery == WatcherIsTold,
        payload == OrdinaryPayload iff state.delivery == ToDeadLetters,
        payload == TerminatePayload iff state.delivery == SuppressedDeadLetter,
      }
    | _ => state.delivery == NothingSent
  }

  // One watcher speaks for all the others, and only its own watches are sent.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:779-783
  val othersGoThroughTheWatcher: bool = match state.call {
    | Watch(watcher) => watcher == OrdinaryActor implies state.delivery != OnWire
    | Unwatch(watcher) => watcher == OrdinaryActor implies state.delivery != OnWire
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:277-278
  val runsOnlyWithTransport: bool = and {
    state.system.in(Set(Up, Stopping, Ended)) implies state.listens,
    state.system == StartFailed implies not(state.listens),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:89-106
  val endsBehindTheTransport: bool = state.system == Ended implies state.shutDown and state.flushed

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    ownAddressIsLocal,
    refusedAddressIsEmpty,
    cacheKeepsWhatLasts,
    nothingIsLostInSilence,
    othersGoThroughTheWatcher,
    runsOnlyWithTransport,
    endsBehindTheTransport,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/RemoteActorRefProviderSpec.scala:45-54
  run localReferenceIsKeptTest = init.then(startWith(false))
    .then(resolveThis(PathAt({ address: SelfRemote, below: Running }))).expect(state.answer == Resolved(Local) and state.asked and invariant)
    .then(resolveThis(PathAt({ address: SelfRemote, below: Running }))).expect(state.answer == Resolved(Local) and not(state.asked) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/RemoteActorRefProviderSpec.scala:56-64
  run missingActorIsLookedUpAgainTest = init.then(startWith(false))
    .then(resolveThis(PathAt({ address: SelfRemote, below: Nobody }))).expect(state.answer == Resolved(EmptyLocal) and state.asked and invariant)
    .then(resolveThis(PathAt({ address: SelfRemote, below: Nobody }))).expect(state.answer == Resolved(EmptyLocal) and state.asked and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/RemoteActorRefProviderSpec.scala:66-74
  run remoteReferenceIsKeptTest = init.then(startWith(false))
    .then(resolveThis(PathAt({ address: Peer, below: Running }))).expect(state.answer == Resolved(Remote) and state.asked and invariant)
    .then(resolveThis(PathAt({ address: Peer, below: Running }))).expect(state.answer == Resolved(Remote) and not(state.asked) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/RemoteActorRefProviderSpec.scala:34-82
  run anchorsTest = init.expect(and {
    anchorAt(SelfRemote) == RootGuardian, anchorAt(Peer) == Remote, anchorAt(PeerWithWrongProtocol) == EmptyLocal,
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1107-1111
  run failedBindRefusesTheSystemTest = init.then(failToBind)
    .expect(state.system == StartFailed and not(state.listens) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:81-106
  run endsInOrderTest = init.then(startWith(true))
    .then(terminate).expect(state.system == Stopping and state.shutDown and invariant)
    .then(transportEnds).expect(state.system == Ended and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:788-795
  run watchWithoutWatcherIsDroppedTest = init.then(startWith(false))
    .then(watchRemote).expect(state.delivery == DroppedWithWarning and invariant)
    .then(unwatchRemote).expect(state.delivery == DroppedSilently and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantCachesEmptyLocalTest = init.then(startWith(false)).then(mutantCachesEmptyLocal).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantAcceptsWrongProtocolTest = init.then(startWith(false)).then(mutantAcceptsWrongProtocol).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantResolvesOwnRemoteAsRemoteTest = init.then(startWith(false)).then(mutantResolvesOwnRemoteAsRemote).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantInterceptsWatcherOwnWatchTest = init.then(startWith(true)).then(mutantInterceptsWatcherOwnWatch).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantDropsRemoteTellSilentlyTest = init.then(startWith(false)).then(mutantDropsRemoteTellSilently).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantShutdownSkipsTransportTest = init.then(startWith(false)).then(mutantShutdownSkipsTransport).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantTransportBindFailureStartsSystemTest =
    init.then(mutantTransportBindFailureStartsSystem).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantPublishesDroppedWatchTest = init.then(startWith(true)).then(mutantPublishesDroppedWatch).expect(not(invariant))
}
