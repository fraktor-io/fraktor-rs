// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// A pooled system has one caller waiting for its last reservation. The caller
// can drop the executor as soon as it wakes, before the ticket returns. The
// closed mailbox must release its link and the termination task must release
// its executor before that wake. A drain can keep the queue alive meanwhile.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:262-272, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1137-1141, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1335-1364, actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:715-717
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:237-250
// Differences: Rust counts strong owners at the last reservation wake. Pekko has no such count or wake.
module final_wake_rules {
  // fraktor-added: the signal samples the owners before the ticket returns.
  type Wake = { owners: int, linkAlive: bool, inDrain: bool }

  // fraktor-added: only the caller may still hold the executor at notification.
  pure def contractHolds(w: Wake, complete: bool): bool =
    if (complete) w.owners == 1 and not(w.linkAlive)
    else w.owners == 0 and not(w.linkAlive) and not(w.inDrain)
}

module final_wake_boundary {
  import final_wake_rules.*

  // fraktor-added: the two ways a continuation can run the last task are distinct tickets.
  type Action = Init | CloseMailbox | Terminate | DispatchDrain | TickDrain | WakeCaller

  // fraktor-added: which worker still holds the executor when the caller wakes.
  type Retained = NoneHeld | MailboxLink | TerminationTask | InternalDrain

  // fraktor-added: the live reservation and the queue are observable before the run.
  type State = { live: int, linkAlive: bool, drainQueued: bool, complete: bool, atWake: Wake }

  // fraktor-added: the state compared by the replay.
  var state: State

  // fraktor-added: select the pool ticket to run.
  var lastAction: Action

  // fraktor-added: the pool has run the guardians' startup tickets.
  pure val initial: State = {
    live: 0, linkAlive: false, drainQueued: false, complete: false,
    atWake: { owners: 0, linkAlive: false, inDrain: false },
  }

  // fraktor-added: the caller owns one reference. A late release adds a second at the wake.
  pure def notify(s: State, retained: Retained): State = {
    ...initial,
    complete: true,
    atWake: {
      owners: if (retained == NoneHeld) 1 else 2,
      linkAlive: retained == MailboxLink,
      inDrain: s.drainQueued,
    },
  }

  // fraktor-added: start with one pooled system.
  action init: bool = all { state' = initial, lastAction' = Init }

  // fraktor-added: a mailbox run or the root guardian's callback task holds the last reservation.
  action queue(ticket: Action): bool = all {
    lastAction == Init,
    state' = {
      ...state, live: 1, linkAlive: ticket == CloseMailbox,
      drainQueued: ticket == DispatchDrain or ticket == TickDrain,
    },
    lastAction' = ticket,
  }

  // fraktor-added: release the closed link or task owner before returning the reservation.
  action wake: bool = all {
    state.live == 1,
    state' = notify(state, NoneHeld),
    lastAction' = WakeCaller,
  }

  // fraktor-added: each walk ends at the observation made by the waiter.
  action step: bool = any { queue(CloseMailbox), queue(Terminate), queue(DispatchDrain), queue(TickDrain), wake }

  // fraktor-added: returning the reservation first keeps an owner until the ticket returns.
  action mutantWake(owner: Retained): bool = all {
    state.live == 1,
    match owner {
      | NoneHeld => false
      | MailboxLink => state.linkAlive
      | TerminationTask => not(state.linkAlive)
      | InternalDrain => state.drainQueued
    },
    state' = notify(state, owner),
    lastAction' = WakeCaller,
  }

  // fraktor-added: the last wake must let the caller release the system.
  val invariant: bool = contractHolds(state.atWake, state.complete)

  // fraktor-added: the actor closes its own mailbox during receive.
  run mailboxTest = init.then(queue(CloseMailbox)).expect(state.linkAlive)
    .then(wake).expect(state.complete and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:237-250
  run terminationTest = init.then(queue(Terminate)).then(wake).expect(state.complete and invariant)

  // fraktor-added: a dispatcher ticket drains the queue around termination.
  run dispatcherDrainTest = init.then(queue(DispatchDrain)).then(wake).expect(state.atWake.inDrain and invariant)

  // fraktor-added: the next scheduler tick drains the queue instead.
  run tickDrainTest = init.then(queue(TickDrain)).then(wake).expect(state.atWake.inDrain and invariant)

  // fraktor-added: the link disappears by the time the ticket returns, too late for the caller.
  run lateLinkTest = init.then(queue(CloseMailbox)).then(mutantWake(MailboxLink))
    .expect(not(state.linkAlive) and state.atWake.linkAlive and not(invariant))

  // fraktor-added: the task returns its work share while still holding the executor.
  run lateTaskTest = init.then(queue(Terminate)).then(mutantWake(TerminationTask)).expect(not(invariant))

  // fraktor-added: a dispatcher drain holds the system across the callback.
  run lateDispatcherDrainTest = init.then(queue(DispatchDrain)).then(mutantWake(InternalDrain))
    .expect(state.atWake.inDrain and not(invariant))

  // fraktor-added: the scheduler drain has the same obligation.
  run lateTickDrainTest = init.then(queue(TickDrain)).then(mutantWake(InternalDrain))
    .expect(state.atWake.inDrain and not(invariant))
}
