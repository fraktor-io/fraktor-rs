// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0, LocalReceptionist.scala:163-253 and
// ReceptionistMessages.scala:75-100, in actor-typed's internal/receptionist package.
//
// Two service keys and two actor incarnations. Each action is one receptionist turn.
// Terminate represents delivery of DeathWatch after an actor's final turn.
// Commands race with that notice before it is delivered. Listed messages are
// the sends of that turn; delivery and callbacks run outside the registry.
//
// Apalache checks 5 steps (quint-verify/local_receptionist.json; 6 steps took 118 s on spark1).
// Five steps reach the core of every run below, written in the actions of `step` alone: the
// longest is a subscriber that stops and registers itself (subscribe, stop, notice, Register of
// the stopped actor, deliver). Breaking the spec in one place for each part of `invariant` (one
// watch for both roles, a conflict by the subscription record after the notice, registrations
// kept after the stop, a second queued notice, a watch kept after the last Deregister, a notice
// queued for a live actor, a stale listing, listings to stopped actors, Deregister from every
// key, a silent Register) is found within 3 steps.
module local_receptionist {
  pure val Keys = Set(0, 1)
  pure val Actors = Set(0, 1)
  pure val QueryProbe = 2

  type Pair = { key: int, actor: int }
  // A watch, or a queued notice, of one role of an actor.
  type Watch = { actor: int, role: int }
  type Command = Register(Pair) | Deregister(Pair) | Find(int) | Subscribe(Pair) | Terminate(int)
    | StopAndRegister(Pair) | Stop(int) | Notice(int) | Deliver(int) | Start
  type Registry = {
    services: Set[Pair],
    subscribers: Set[Pair],
    alive: Set[int],
    running: bool,
    watched: Set[Watch],
    queued: Set[Watch],
  }
  type Listing = { recipient: int, key: int, instances: Set[int] }
  type Output = { listings: Set[Listing], acknowledged: bool }
  type Step = { state: Registry, sent: Output }

  pure val Service = 0
  pure val Subscriber = 1

  var registry: Registry
  var before: Registry
  var command: Command
  var output: Output

  pure val empty = { services: Set(), subscribers: Set(), alive: Actors, running: true, watched: Set(), queued: Set() }
  pure val silent = { listings: Set(), acknowledged: false }
  pure def registered(state: Registry, actor: int): bool = state.services.exists(p => p.actor == actor)
  pure def subscribed(state: Registry, actor: int): bool = state.subscribers.exists(p => p.actor == actor)
  pure def watching(state: Registry, actor: int, role: int): bool = state.watched.contains({ actor: actor, role: role })
  pure def instances(state: Registry, key: int): Set[int] =
    state.services.filter(p => p.key == key).map(p => p.actor)
  pure def listing(state: Registry, key: int, recipient: int): Listing =
    { recipient: recipient, key: key, instances: instances(state, key) }
  // Listings that reach a running subscriber; one sent to a stopped actor goes to dead letters.
  pure def notify(state: Registry, changedKeys: Set[int]): Set[Listing] =
    state.subscribers.filter(p => changedKeys.contains(p.key) and state.alive.contains(p.actor))
      .map(p => listing(state, p.key, p.actor))
  pure def merge(a: Output, b: Output): Output =
    { listings: a.listings.union(b.listings), acknowledged: a.acknowledged or b.acknowledged }

  // A failed receptionist stops; StopSupervisor keeps no state, so later commands reach no one.
  pure def stopped(state: Registry): Registry =
    { ...state, services: Set(), subscribers: Set(), running: false, watched: Set(), queued: Set() }

  // DeathWatch keeps the first queued notice of an actor (DeathWatch.scala:118-120) and drops a
  // later Terminated of the same actor (:82-94). A watch of a stopped actor is answered at once.
  pure def queueNotice(state: Registry, actor: int, role: int): Registry =
    if (state.queued.exists(q => q.actor == actor)) state
    else { ...state, queued: state.queued.union(Set({ actor: actor, role: role })) }
  pure def watchOn(state: Registry, actor: int, role: int): Registry =
    if (state.alive.contains(actor)) { ...state, watched: state.watched.union(Set({ actor: actor, role: role })) }
    else queueNotice(state, actor, role)

  // Each role is watched with its own termination message (LocalReceptionist.scala:187-188,
  // 225-226). A live watch of the other role fails checkWatchingSame (DeathWatch.scala:126-131)
  // before any reply. Once the death notice has removed that watch, the new watch passes.
  pure def registerStep(state: Registry, key: int, actor: int): Step = {
    val pair = { key: key, actor: actor }
    if (not(state.running)) { state: state, sent: silent }
    else if (not(registered(state, actor)) and watching(state, actor, Subscriber)) { state: stopped(state), sent: silent }
    else {
      val watchedState = if (registered(state, actor)) state else watchOn(state, actor, Service)
      val updated = { ...watchedState, services: watchedState.services.union(Set(pair)) }
      { state: updated, sent: { listings: notify(updated, Set(key)), acknowledged: true } }
    }
  }

  pure def subscribeStep(state: Registry, key: int, actor: int): Step = {
    val pair = { key: key, actor: actor }
    if (not(state.running)) { state: state, sent: silent }
    else if (not(subscribed(state, actor)) and watching(state, actor, Service)) { state: stopped(state), sent: silent }
    else {
      val watchedState = if (subscribed(state, actor)) state else watchOn(state, actor, Subscriber)
      val updated = { ...watchedState, subscribers: watchedState.subscribers.union(Set(pair)) }
      val first = if (updated.alive.contains(actor)) Set(listing(updated, key, actor)) else Set()
      { state: updated, sent: { listings: first, acknowledged: false } }
    }
  }

  // Deregister cancels the service watch and its queued notice with the last service
  // (LocalReceptionist.scala:197-203, DeathWatch.scala:68-76).
  pure def deregisterStep(state: Registry, key: int, actor: int): Step = {
    val pair = { key: key, actor: actor }
    if (not(state.running) or not(registered(state, actor))) { state: state, sent: silent }
    else {
      val removed = { ...state, services: state.services.exclude(Set(pair)) }
      val updated = if (registered(removed, actor)) removed
        else {
          ...removed,
          watched: removed.watched.exclude(Set({ actor: actor, role: Service })),
          queued: removed.queued.filter(q => q.actor != actor),
        }
      { state: updated, sent: { listings: notify(updated, Set(key)), acknowledged: true } }
    }
  }

  pure def findStep(state: Registry, key: int): Step =
    if (state.running) { state: state, sent: { listings: Set(listing(state, key, QueryProbe)), acknowledged: false } }
    else { state: state, sent: silent }

  pure def stopStep(state: Registry, actor: int): Step =
    { state: { ...state, alive: state.alive.exclude(Set(actor)) }, sent: silent }

  // The death notice (a system message) removes the live watch and queues its termination message.
  pure def noticeStep(state: Registry, actor: int): Step = {
    val roles = state.watched.filter(w => w.actor == actor)
    val unwatched = { ...state, watched: state.watched.exclude(roles) }
    val queuedState = roles.fold(unwatched, (acc, w) => queueNotice(acc, w.actor, w.role))
    { state: queuedState, sent: silent }
  }

  // The queued termination message removes the role it names (LocalReceptionist.scala:239-253).
  pure def deliverStep(state: Registry, actor: int): Step = {
    val notices = state.queued.filter(q => q.actor == actor)
    val popped = { ...state, queued: state.queued.exclude(notices) }
    if (not(state.running)) { state: popped, sent: silent }
    else if (notices.exists(q => q.role == Service)) {
      val changedKeys = popped.services.filter(p => p.actor == actor).map(p => p.key)
      val updated = { ...popped, services: popped.services.filter(p => p.actor != actor) }
      { state: updated, sent: { listings: notify(updated, changedKeys), acknowledged: false } }
    } else if (notices.exists(q => q.role == Subscriber)) {
      { state: { ...popped, subscribers: popped.subscribers.filter(p => p.actor != actor) }, sent: silent }
    } else { state: popped, sent: silent }
  }

  // An actor stops, and the receptionist handles the death notice and then the queued message.
  pure def terminateStep(state: Registry, actor: int): Step = {
    val noticed = noticeStep(stopStep(state, actor).state, actor).state
    deliverStep(noticed, actor)
  }

  // An actor registers itself in PostStop. The receptionist handles the death notice (a system
  // message) before the Register, and the Register before the queued termination message.
  pure def stopAndRegisterStep(state: Registry, key: int, actor: int): Step = {
    val noticed = noticeStep(stopStep(state, actor).state, actor).state
    val registration = registerStep(noticed, key, actor)
    val delivered = deliverStep(registration.state, actor)
    { state: delivered.state, sent: merge(registration.sent, delivered.sent) }
  }

  action init = all {
    registry' = empty,
    before' = empty,
    command' = Start,
    output' = silent,
  }

  action apply(cmd: Command, step: Step): bool = all {
    registry' = step.state,
    before' = registry,
    command' = cmd,
    output' = step.sent,
  }

  action register(key: int, actor: int): bool = all {
    registry.alive.contains(actor),
    apply(Register({ key: key, actor: actor }), registerStep(registry, key, actor)),
  }

  action deregister(key: int, actor: int): bool =
    apply(Deregister({ key: key, actor: actor }), deregisterStep(registry, key, actor))

  action find(key: int): bool = apply(Find(key), findStep(registry, key))

  action subscribe(key: int, actor: int): bool = all {
    registry.alive.contains(actor),
    apply(Subscribe({ key: key, actor: actor }), subscribeStep(registry, key, actor)),
  }

  action terminate(actor: int): bool = all {
    registry.alive.contains(actor),
    apply(Terminate(actor), terminateStep(registry, actor)),
  }

  action stopAndRegister(key: int, actor: int): bool = all {
    registry.alive.contains(actor),
    apply(StopAndRegister({ key: key, actor: actor }), stopAndRegisterStep(registry, key, actor)),
  }

  // The steps of a termination, apart, so that commands can come between them.
  action stop(actor: int): bool = all {
    registry.alive.contains(actor),
    apply(Stop(actor), stopStep(registry, actor)),
  }

  action notice(actor: int): bool = all {
    not(registry.alive.contains(actor)),
    registry.watched.exists(w => w.actor == actor),
    apply(Notice(actor), noticeStep(registry, actor)),
  }

  action deliver(actor: int): bool = all {
    registry.queued.exists(q => q.actor == actor),
    apply(Deliver(actor), deliverStep(registry, actor)),
  }

  // A stopped actor can still be named: a Register or Subscribe sent before it stopped.
  action registerStopped(key: int, actor: int): bool = all {
    not(registry.alive.contains(actor)),
    apply(Register({ key: key, actor: actor }), registerStep(registry, key, actor)),
  }

  action subscribeStopped(key: int, actor: int): bool = all {
    not(registry.alive.contains(actor)),
    apply(Subscribe({ key: key, actor: actor }), subscribeStep(registry, key, actor)),
  }

  action step = {
    nondet actor = Actors.oneOf()
    nondet key = Keys.oneOf()
    any {
      register(key, actor),
      deregister(key, actor),
      find(key),
      subscribe(key, actor),
      stop(actor),
      notice(actor),
      deliver(actor),
      registerStopped(key, actor),
      subscribeStopped(key, actor),
    }
  }

  // Invariants, stated from DeathWatch's bookkeeping rather than from the transitions.
  val oneWatchPerActor = registry.watched.forall(a => registry.watched.forall(b => a.actor == b.actor implies a.role == b.role))
  val oneQueuedNoticePerActor = registry.queued.forall(a => registry.queued.forall(b => a.actor == b.actor implies a == b))
  val liveRolesAreWatched = registry.running implies registry.alive.forall(actor =>
    registered(registry, actor) == watching(registry, actor, Service)
      and subscribed(registry, actor) == watching(registry, actor, Subscriber))
  val onlyStoppedActorsHaveQueuedNotices = registry.queued.forall(q => not(registry.alive.contains(q.actor)))
  val stoppedKeepsNothing = registry.running or
    (registry.services == Set() and registry.subscribers == Set() and registry.watched == Set() and registry.queued == Set())
  val accurateListings = output.listings.forall(l => l.instances == instances(registry, l.key))
  val listingsReachLiveActors = output.listings.forall(l => l.recipient == QueryProbe or registry.alive.contains(l.recipient))
  val preservesOtherKeys = match command {
    | Deregister(p) => Keys.exclude(Set(p.key)).forall(key => instances(before, key) == instances(registry, key))
    | _ => true
  }
  // A service termination removes the actor from every key (LocalReceptionist.scala:239-246).
  val serviceTerminationRemovesRegistrations = match command {
    | Deliver(actor) => before.queued.contains({ actor: actor, role: Service }) implies not(registered(registry, actor))
    | _ => true
  }
  // Every successful registration publishes an update, including duplicates (LocalReceptionist.scala:185-193).
  val registrationsNotifySubscribers = match command {
    | Register(p) => registry.running implies notify(registry, Set(p.key)).subseteq(output.listings)
    | _ => true
  }
  // The receptionist stops exactly when a command asks to watch an actor that is still watched
  // for its other role (checkWatchingSame); a stopped receptionist does not start again.
  val stopsOnlyOnAWatchConflict = match command {
    | Register(p) => registry.running ==
      (before.running and (registered(before, p.actor) or not(before.watched.contains({ actor: p.actor, role: Subscriber }))))
    | Subscribe(p) => registry.running ==
      (before.running and (subscribed(before, p.actor) or not(before.watched.contains({ actor: p.actor, role: Service }))))
    | Start => registry.running
    | StopAndRegister(_) => true
    | _ => registry.running == before.running
  }
  val acknowledgements = match command {
    | Register(_) => output.acknowledged == registry.running
    | Deregister(p) => output.acknowledged == (before.running and registered(before, p.actor))
    | StopAndRegister(_) => output.acknowledged == registry.running
    | _ => not(output.acknowledged)
  }
  val invariant = oneWatchPerActor and oneQueuedNoticePerActor and liveRolesAreWatched
    and onlyStoppedActorsHaveQueuedNotices and stoppedKeepsNothing and accurateListings
    and listingsReachLiveActors and preservesOtherKeys and serviceTerminationRemovesRegistrations
    and registrationsNotifySubscribers and stopsOnlyOnAWatchConflict and acknowledgements

  run duplicateRegistrationTest = init
    .then(subscribe(0, 1))
    .then(register(0, 0))
    .then(register(0, 0))
    .expect(output.listings == Set({ recipient: 1, key: 0, instances: Set(0) }))
    .then(find(0))
    .expect(invariant)

  run deregisterOneKeyTest = init
    .then(deregister(0, 0))
    .then(subscribe(0, 1))
    .then(subscribe(1, 1))
    .then(register(0, 0))
    .then(register(1, 0))
    .then(deregister(0, 0))
    .then(find(1))
    .expect(output.listings == Set({ recipient: QueryProbe, key: 1, instances: Set(0) }))
    .then(deregister(0, 0))
    .expect(invariant)

  run terminationTest = init
    .then(subscribe(0, 1))
    .then(subscribe(1, 1))
    .then(register(0, 0))
    .then(register(1, 0))
    .then(terminate(0))
    .expect(output.listings.size() == 2 and invariant)
    .then(deregister(0, 0))
    .then(terminate(1))
    .expect(output.listings == Set())
    .then(find(0))
    .expect(invariant)

  run duplicateSubscriptionTest = init
    .then(register(0, 0))
    .then(subscribe(0, 1))
    .then(subscribe(0, 1))
    .expect(output.listings.size() == 1)
    .then(deregister(0, 0))
    .expect(output.listings.size() == 1 and invariant)

  run registerThenSubscribeTest = init
    .then(subscribe(0, 1))
    .then(register(0, 0))
    .expect(output.listings == Set({ recipient: 1, key: 0, instances: Set(0) }))
    .then(subscribe(0, 0))
    .expect(output == silent and not(registry.running))
    .then(find(0))
    .expect(output == silent)
    .then(register(1, 1))
    .expect(output == silent and invariant)

  run subscribeThenRegisterTest = init
    .then(subscribe(0, 1))
    .then(subscribe(1, 0))
    .expect(output.listings == Set({ recipient: 0, key: 1, instances: Set() }))
    .then(register(0, 0))
    .expect(output == silent and not(registry.running))
    .then(subscribe(0, 1))
    .expect(output == silent)
    .then(find(0))
    .expect(output == silent and invariant)

  // The last Deregister ends the service watch (LocalReceptionist.scala:202-203), so the actor
  // can subscribe; a later Register meets the subscriber watch (DeathWatch.scala:126-131).
  run lastDeregisterAllowsSubscribeTest = init
    .then(register(0, 0))
    .then(deregister(0, 0))
    .then(subscribe(1, 0))
    .expect(registry.running and output.listings == Set({ recipient: 0, key: 1, instances: Set() }) and invariant)
    .then(register(0, 0))
    .expect(output == silent and not(registry.running) and invariant)

  // A service left under another key keeps its watch (LocalReceptionist.scala:196-203).
  run partialDeregisterKeepsServiceWatchTest = init
    .then(register(0, 0))
    .then(register(1, 0))
    .then(deregister(0, 0))
    .then(subscribe(0, 0))
    .expect(output == silent and not(registry.running) and invariant)

  // Pekko v2.0.0 run: the subscriber registers itself in PostStop. When the death notice comes
  // first, the Register passes and the stopped service stays listed: its notice is dropped behind
  // the queued SubscriberTerminated. (When the Register comes first the watch conflict stops the
  // receptionist, as in subscribeThenRegisterTest.)
  run registerWhileSubscriberNoticeQueuedTest = init
    .then(subscribe(0, 1))
    .then(subscribe(0, 0))
    .then(stopAndRegister(0, 0))
    .expect(registry.running and output.acknowledged
      and output.listings == Set({ recipient: 1, key: 0, instances: Set(0) }))
    .then(find(0))
    .expect(output.listings == Set({ recipient: QueryProbe, key: 0, instances: Set(0) }) and invariant)
}
