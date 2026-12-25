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
  pure val Service = 0
  pure val Subscriber = 1

  pure val CMD_START = 0
  pure val CMD_REGISTER = 1
  pure val CMD_DEREGISTER = 2
  pure val CMD_FIND = 3
  pure val CMD_SUBSCRIBE = 4
  pure val CMD_TERMINATE = 5
  pure val CMD_STOP_AND_REGISTER = 6
  pure val CMD_STOP = 7
  pure val CMD_NOTICE = 8
  pure val CMD_DELIVER = 9

  // Pure boolean encoding of the 2-key x 2-actor registry (replaces 5 Set[Record]/Set[int] fields).
  type Registry = {
    s00: bool, s01: bool, s10: bool, s11: bool,
    sub00: bool, sub01: bool, sub10: bool, sub11: bool,
    alive0: bool, alive1: bool,
    running: bool,
    w0Svc: bool, w0Sub: bool, w1Svc: bool, w1Sub: bool,
    q0Svc: bool, q0Sub: bool, q1Svc: bool, q1Sub: bool,
  }

  // Pure boolean encoding of Output.listings for (recipient in {0, 1, QueryProbe=2}) x (key in {0, 1}).
  // Each key shares its two instance-membership bits across all recipients notified in the same turn.
  type Output = {
    l00: bool, l01: bool, l10: bool, l11: bool, lq0: bool, lq1: bool,
    k0a0: bool, k0a1: bool, k1a0: bool, k1a1: bool,
    acknowledged: bool,
  }

  type Step = { state: Registry, sent: Output }

  var registry: Registry
  var before: Registry
  var cmdTag: int
  var cmdKey: int
  var cmdActor: int
  var output: Output

  pure val empty: Registry = {
    s00: false, s01: false, s10: false, s11: false,
    sub00: false, sub01: false, sub10: false, sub11: false,
    alive0: true, alive1: true,
    running: true,
    w0Svc: false, w0Sub: false, w1Svc: false, w1Sub: false,
    q0Svc: false, q0Sub: false, q1Svc: false, q1Sub: false,
  }

  pure val silent: Output = {
    l00: false, l01: false, l10: false, l11: false, lq0: false, lq1: false,
    k0a0: false, k0a1: false, k1a0: false, k1a1: false,
    acknowledged: false,
  }

  pure def isAlive(state: Registry, actor: int): bool =
    if (actor == 0) state.alive0 else state.alive1

  pure def hasService(state: Registry, key: int, actor: int): bool =
    if (key == 0) (if (actor == 0) state.s00 else state.s01)
    else (if (actor == 0) state.s10 else state.s11)

  pure def registered(state: Registry, actor: int): bool =
    if (actor == 0) (state.s00 or state.s10) else (state.s01 or state.s11)

  pure def subscribed(state: Registry, actor: int): bool =
    if (actor == 0) (state.sub00 or state.sub10) else (state.sub01 or state.sub11)

  pure def watching(state: Registry, actor: int, role: int): bool =
    if (actor == 0) (if (role == Service) state.w0Svc else state.w0Sub)
    else (if (role == Service) state.w1Svc else state.w1Sub)

  pure def queuedRole(state: Registry, actor: int, role: int): bool =
    if (actor == 0) (if (role == Service) state.q0Svc else state.q0Sub)
    else (if (role == Service) state.q1Svc else state.q1Sub)

  pure def hasQueued(state: Registry, actor: int): bool =
    if (actor == 0) (state.q0Svc or state.q0Sub) else (state.q1Svc or state.q1Sub)

  pure def hasWatch(state: Registry, actor: int): bool =
    if (actor == 0) (state.w0Svc or state.w0Sub) else (state.w1Svc or state.w1Sub)

  pure def notifyKeys(state: Registry, k0: bool, k1: bool, ack: bool): Output = {
    l00: k0 and state.sub00 and state.alive0,
    l01: k1 and state.sub10 and state.alive0,
    l10: k0 and state.sub01 and state.alive1,
    l11: k1 and state.sub11 and state.alive1,
    lq0: false, lq1: false,
    k0a0: k0 and state.s00, k0a1: k0 and state.s01,
    k1a0: k1 and state.s10, k1a1: k1 and state.s11,
    acknowledged: ack,
  }

  pure def singleListing(state: Registry, key: int, recipient: int): Output = {
    l00: recipient == 0 and key == 0,
    l01: recipient == 0 and key == 1,
    l10: recipient == 1 and key == 0,
    l11: recipient == 1 and key == 1,
    lq0: recipient == 2 and key == 0,
    lq1: recipient == 2 and key == 1,
    k0a0: key == 0 and state.s00, k0a1: key == 0 and state.s01,
    k1a0: key == 1 and state.s10, k1a1: key == 1 and state.s11,
    acknowledged: false,
  }

  pure def merge(a: Output, b: Output): Output = {
    val bHasK0 = b.l00 or b.l10 or b.lq0
    val bHasK1 = b.l01 or b.l11 or b.lq1
    {
      l00: a.l00 or b.l00, l01: a.l01 or b.l01,
      l10: a.l10 or b.l10, l11: a.l11 or b.l11,
      lq0: a.lq0 or b.lq0, lq1: a.lq1 or b.lq1,
      k0a0: if (bHasK0) b.k0a0 else a.k0a0, k0a1: if (bHasK0) b.k0a1 else a.k0a1,
      k1a0: if (bHasK1) b.k1a0 else a.k1a0, k1a1: if (bHasK1) b.k1a1 else a.k1a1,
      acknowledged: a.acknowledged or b.acknowledged,
    }
  }

  pure def listingCount(o: Output): int =
    (if (o.l00) 1 else 0) + (if (o.l01) 1 else 0) +
    (if (o.l10) 1 else 0) + (if (o.l11) 1 else 0) +
    (if (o.lq0) 1 else 0) + (if (o.lq1) 1 else 0)

  // A failed receptionist stops; StopSupervisor keeps no state, so later commands reach no one.
  pure def stopped(state: Registry): Registry = {
    s00: false, s01: false, s10: false, s11: false,
    sub00: false, sub01: false, sub10: false, sub11: false,
    alive0: state.alive0, alive1: state.alive1,
    running: false,
    w0Svc: false, w0Sub: false, w1Svc: false, w1Sub: false,
    q0Svc: false, q0Sub: false, q1Svc: false, q1Sub: false,
  }

  // DeathWatch keeps the first queued notice of an actor (DeathWatch.scala:118-120) and drops a
  // later Terminated of the same actor (:82-94). A watch of a stopped actor is answered at once.
  pure def watchOn(state: Registry, actor: int, role: int): Registry =
    if (isAlive(state, actor)) {
      ...state,
      w0Svc: state.w0Svc or (actor == 0 and role == Service),
      w0Sub: state.w0Sub or (actor == 0 and role == Subscriber),
      w1Svc: state.w1Svc or (actor == 1 and role == Service),
      w1Sub: state.w1Sub or (actor == 1 and role == Subscriber),
    } else if (hasQueued(state, actor)) state
    else {
      ...state,
      q0Svc: state.q0Svc or (actor == 0 and role == Service),
      q0Sub: state.q0Sub or (actor == 0 and role == Subscriber),
      q1Svc: state.q1Svc or (actor == 1 and role == Service),
      q1Sub: state.q1Sub or (actor == 1 and role == Subscriber),
    }

  // Each role is watched with its own termination message (LocalReceptionist.scala:187-188,
  // 225-226). A live watch of the other role fails checkWatchingSame (DeathWatch.scala:126-131)
  // before any reply. Once the death notice has removed that watch, the new watch passes.
  pure def registerStep(state: Registry, key: int, actor: int): Step =
    if (not(state.running)) { state: state, sent: silent }
    else if (not(registered(state, actor)) and watching(state, actor, Subscriber)) { state: stopped(state), sent: silent }
    else {
      val watchedState = if (registered(state, actor)) state else watchOn(state, actor, Service)
      val updated = {
        ...watchedState,
        s00: watchedState.s00 or (key == 0 and actor == 0),
        s01: watchedState.s01 or (key == 0 and actor == 1),
        s10: watchedState.s10 or (key == 1 and actor == 0),
        s11: watchedState.s11 or (key == 1 and actor == 1),
      }
      { state: updated, sent: notifyKeys(updated, key == 0, key == 1, true) }
    }

  pure def subscribeStep(state: Registry, key: int, actor: int): Step =
    if (not(state.running)) { state: state, sent: silent }
    else if (not(subscribed(state, actor)) and watching(state, actor, Service)) { state: stopped(state), sent: silent }
    else {
      val watchedState = if (subscribed(state, actor)) state else watchOn(state, actor, Subscriber)
      val updated = {
        ...watchedState,
        sub00: watchedState.sub00 or (key == 0 and actor == 0),
        sub01: watchedState.sub01 or (key == 0 and actor == 1),
        sub10: watchedState.sub10 or (key == 1 and actor == 0),
        sub11: watchedState.sub11 or (key == 1 and actor == 1),
      }
      val first = if (isAlive(updated, actor)) singleListing(updated, key, actor) else silent
      { state: updated, sent: first }
    }

  // Deregister cancels the service watch and its queued notice with the last service
  // (LocalReceptionist.scala:197-203, DeathWatch.scala:68-76).
  pure def deregisterStep(state: Registry, key: int, actor: int): Step =
    if (not(state.running) or not(registered(state, actor))) { state: state, sent: silent }
    else {
      val removed = {
        ...state,
        s00: state.s00 and not(key == 0 and actor == 0),
        s01: state.s01 and not(key == 0 and actor == 1),
        s10: state.s10 and not(key == 1 and actor == 0),
        s11: state.s11 and not(key == 1 and actor == 1),
      }
      val updated = if (registered(removed, actor)) removed
        else {
          ...removed,
          w0Svc: removed.w0Svc and actor != 0,
          w1Svc: removed.w1Svc and actor != 1,
          q0Svc: removed.q0Svc and actor != 0,
          q0Sub: removed.q0Sub and actor != 0,
          q1Svc: removed.q1Svc and actor != 1,
          q1Sub: removed.q1Sub and actor != 1,
        }
      { state: updated, sent: notifyKeys(updated, key == 0, key == 1, true) }
    }

  pure def findStep(state: Registry, key: int): Step =
    if (state.running) { state: state, sent: singleListing(state, key, 2) }
    else { state: state, sent: silent }

  pure def stopStep(state: Registry, actor: int): Step =
    { state: { ...state, alive0: state.alive0 and actor != 0, alive1: state.alive1 and actor != 1 }, sent: silent }

  // The death notice (a system message) removes the live watch and queues its termination message.
  pure def noticeStep(state: Registry, actor: int): Step =
    if (actor == 0) {
      val canQueue = not(state.q0Svc or state.q0Sub)
      {
        state: {
          ...state,
          w0Svc: false, w0Sub: false,
          q0Svc: state.q0Svc or (canQueue and state.w0Svc),
          q0Sub: state.q0Sub or (canQueue and not(state.w0Svc) and state.w0Sub),
        },
        sent: silent,
      }
    } else {
      val canQueue = not(state.q1Svc or state.q1Sub)
      {
        state: {
          ...state,
          w1Svc: false, w1Sub: false,
          q1Svc: state.q1Svc or (canQueue and state.w1Svc),
          q1Sub: state.q1Sub or (canQueue and not(state.w1Svc) and state.w1Sub),
        },
        sent: silent,
      }
    }

  // The queued termination message removes the role it names (LocalReceptionist.scala:239-253).
  pure def deliverStep(state: Registry, actor: int): Step = {
    val svcNotice = queuedRole(state, actor, Service)
    val subNotice = queuedRole(state, actor, Subscriber)
    val popped = {
      ...state,
      q0Svc: state.q0Svc and actor != 0,
      q0Sub: state.q0Sub and actor != 0,
      q1Svc: state.q1Svc and actor != 1,
      q1Sub: state.q1Sub and actor != 1,
    }
    if (not(state.running)) { state: popped, sent: silent }
    else if (svcNotice) {
      val k0Changed = hasService(popped, 0, actor)
      val k1Changed = hasService(popped, 1, actor)
      val updated = {
        ...popped,
        s00: popped.s00 and actor != 0,
        s01: popped.s01 and actor != 1,
        s10: popped.s10 and actor != 0,
        s11: popped.s11 and actor != 1,
      }
      { state: updated, sent: notifyKeys(updated, k0Changed, k1Changed, false) }
    } else if (subNotice) {
      {
        state: {
          ...popped,
          sub00: popped.sub00 and actor != 0,
          sub01: popped.sub01 and actor != 1,
          sub10: popped.sub10 and actor != 0,
          sub11: popped.sub11 and actor != 1,
        },
        sent: silent,
      }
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
    cmdTag' = CMD_START,
    cmdKey' = 0,
    cmdActor' = 0,
    output' = silent,
  }

  action apply(tag: int, key: int, actor: int, res: Step): bool = all {
    registry' = res.state,
    before' = registry,
    cmdTag' = tag,
    cmdKey' = key,
    cmdActor' = actor,
    output' = res.sent,
  }

  action register(key: int, actor: int): bool =
    apply(CMD_REGISTER, key, actor, registerStep(registry, key, actor))

  action deregister(key: int, actor: int): bool =
    apply(CMD_DEREGISTER, key, actor, deregisterStep(registry, key, actor))

  action find(key: int): bool = apply(CMD_FIND, key, 0, findStep(registry, key))

  action subscribe(key: int, actor: int): bool =
    apply(CMD_SUBSCRIBE, key, actor, subscribeStep(registry, key, actor))

  action terminate(actor: int): bool = all {
    isAlive(registry, actor),
    apply(CMD_TERMINATE, 0, actor, terminateStep(registry, actor)),
  }

  action stopAndRegister(key: int, actor: int): bool = all {
    isAlive(registry, actor),
    apply(CMD_STOP_AND_REGISTER, key, actor, stopAndRegisterStep(registry, key, actor)),
  }

  // The steps of a termination, apart, so that commands can come between them.
  action stop(actor: int): bool = all {
    isAlive(registry, actor),
    apply(CMD_STOP, 0, actor, stopStep(registry, actor)),
  }

  action notice(actor: int): bool = all {
    not(isAlive(registry, actor)),
    hasWatch(registry, actor),
    apply(CMD_NOTICE, 0, actor, noticeStep(registry, actor)),
  }

  action deliver(actor: int): bool = all {
    hasQueued(registry, actor),
    apply(CMD_DELIVER, 0, actor, deliverStep(registry, actor)),
  }

  action step = any {
    { nondet actor = Set(0, 1).oneOf()
      nondet key = Set(0, 1).oneOf()
      register(key, actor) },
    { nondet actor = Set(0, 1).oneOf()
      nondet key = Set(0, 1).oneOf()
      deregister(key, actor) },
    { nondet key = Set(0, 1).oneOf()
      find(key) },
    { nondet actor = Set(0, 1).oneOf()
      nondet key = Set(0, 1).oneOf()
      subscribe(key, actor) },
    { nondet actor = Set(0, 1).oneOf()
      stop(actor) },
    { nondet actor = Set(0, 1).oneOf()
      notice(actor) },
    { nondet actor = Set(0, 1).oneOf()
      deliver(actor) },
  }

  // Invariants, stated from DeathWatch's bookkeeping rather than from the transitions.
  val oneWatchPerActor =
    not(registry.w0Svc and registry.w0Sub) and not(registry.w1Svc and registry.w1Sub)
  val oneQueuedNoticePerActor =
    not(registry.q0Svc and registry.q0Sub) and not(registry.q1Svc and registry.q1Sub)
  val liveRolesAreWatched = registry.running implies and {
    registry.alive0 implies (registered(registry, 0) == registry.w0Svc and subscribed(registry, 0) == registry.w0Sub),
    registry.alive1 implies (registered(registry, 1) == registry.w1Svc and subscribed(registry, 1) == registry.w1Sub),
  }
  val onlyStoppedActorsHaveQueuedNotices =
    ((registry.q0Svc or registry.q0Sub) implies not(registry.alive0)) and
    ((registry.q1Svc or registry.q1Sub) implies not(registry.alive1))
  val stoppedKeepsNothing = registry.running or and {
    not(registry.s00), not(registry.s01), not(registry.s10), not(registry.s11),
    not(registry.sub00), not(registry.sub01), not(registry.sub10), not(registry.sub11),
    not(registry.w0Svc), not(registry.w0Sub), not(registry.w1Svc), not(registry.w1Sub),
    not(registry.q0Svc), not(registry.q0Sub), not(registry.q1Svc), not(registry.q1Sub),
  }
  val accurateListings = and {
    (output.l00 or output.l10 or output.lq0) implies (output.k0a0 == registry.s00 and output.k0a1 == registry.s01),
    (output.l01 or output.l11 or output.lq1) implies (output.k1a0 == registry.s10 and output.k1a1 == registry.s11),
  }
  val listingsReachLiveActors =
    ((output.l00 or output.l01) implies registry.alive0) and
    ((output.l10 or output.l11) implies registry.alive1)
  val preservesOtherKeys = cmdTag == CMD_DEREGISTER implies (
    if (cmdKey == 0) (before.s10 == registry.s10 and before.s11 == registry.s11)
    else (before.s00 == registry.s00 and before.s01 == registry.s01)
  )
  // A service termination removes the actor from every key (LocalReceptionist.scala:239-246).
  val serviceTerminationRemovesRegistrations = cmdTag == CMD_DELIVER implies (
    queuedRole(before, cmdActor, Service) implies not(registered(registry, cmdActor))
  )
  // Every successful registration publishes an update, including duplicates (LocalReceptionist.scala:185-193).
  val registrationsNotifySubscribers = cmdTag == CMD_REGISTER implies (
    registry.running implies (
      if (cmdKey == 0)
        ((registry.sub00 and registry.alive0) implies (output.l00 and output.k0a0 == registry.s00 and output.k0a1 == registry.s01)) and
        ((registry.sub01 and registry.alive1) implies (output.l10 and output.k0a0 == registry.s00 and output.k0a1 == registry.s01))
      else
        ((registry.sub10 and registry.alive0) implies (output.l01 and output.k1a0 == registry.s10 and output.k1a1 == registry.s11)) and
        ((registry.sub11 and registry.alive1) implies (output.l11 and output.k1a0 == registry.s10 and output.k1a1 == registry.s11))
    )
  )
  // The receptionist stops exactly when a command asks to watch an actor that is still watched
  // for its other role (checkWatchingSame); a stopped receptionist does not start again.
  val stopsOnlyOnAWatchConflict =
    if (cmdTag == CMD_REGISTER)
      registry.running == (before.running and (registered(before, cmdActor) or not(watching(before, cmdActor, Subscriber))))
    else if (cmdTag == CMD_SUBSCRIBE)
      registry.running == (before.running and (subscribed(before, cmdActor) or not(watching(before, cmdActor, Service))))
    else if (cmdTag == CMD_START) registry.running
    else if (cmdTag == CMD_STOP_AND_REGISTER) true
    else registry.running == before.running
  val acknowledgements =
    if (cmdTag == CMD_REGISTER or cmdTag == CMD_STOP_AND_REGISTER) output.acknowledged == registry.running
    else if (cmdTag == CMD_DEREGISTER) output.acknowledged == (before.running and registered(before, cmdActor))
    else not(output.acknowledged)

  val invariant = oneWatchPerActor and oneQueuedNoticePerActor and liveRolesAreWatched
    and onlyStoppedActorsHaveQueuedNotices and stoppedKeepsNothing and accurateListings
    and listingsReachLiveActors and preservesOtherKeys and serviceTerminationRemovesRegistrations
    and registrationsNotifySubscribers and stopsOnlyOnAWatchConflict and acknowledgements

  run duplicateRegistrationTest = init
    .then(subscribe(0, 1))
    .then(register(0, 0))
    .then(register(0, 0))
    .expect(output.l10 and output.k0a0 and not(output.k0a1) and listingCount(output) == 1)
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
    .expect(output.lq1 and output.k1a0 and not(output.k1a1) and listingCount(output) == 1)
    .then(deregister(0, 0))
    .expect(invariant)

  run terminationTest = init
    .then(subscribe(0, 1))
    .then(subscribe(1, 1))
    .then(register(0, 0))
    .then(register(1, 0))
    .then(terminate(0))
    .expect(listingCount(output) == 2 and invariant)
    .then(deregister(0, 0))
    .then(terminate(1))
    .expect(listingCount(output) == 0)
    .then(find(0))
    .expect(invariant)

  run duplicateSubscriptionTest = init
    .then(register(0, 0))
    .then(subscribe(0, 1))
    .then(subscribe(0, 1))
    .expect(listingCount(output) == 1)
    .then(deregister(0, 0))
    .expect(listingCount(output) == 1 and invariant)

  run registerThenSubscribeTest = init
    .then(subscribe(0, 1))
    .then(register(0, 0))
    .expect(output.l10 and output.k0a0 and not(output.k0a1) and listingCount(output) == 1)
    .then(subscribe(0, 0))
    .expect(output == silent and not(registry.running))
    .then(find(0))
    .expect(output == silent)
    .then(register(1, 1))
    .expect(output == silent and invariant)

  run subscribeThenRegisterTest = init
    .then(subscribe(0, 1))
    .then(subscribe(1, 0))
    .expect(output.l01 and not(output.k1a0) and not(output.k1a1) and listingCount(output) == 1)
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
    .expect(registry.running and output.l01 and not(output.k1a0) and not(output.k1a1) and listingCount(output) == 1 and invariant)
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
      and output.l10 and output.k0a0 and not(output.k0a1) and listingCount(output) == 1)
    .then(find(0))
    .expect(output.lq0 and output.k0a0 and not(output.k0a1) and listingCount(output) == 1 and invariant)
}
