// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// actor_event_bus_swap: how the thread that uses an actor event bus and the
// thread on which a subscriber stops change the subscriptions at the same time
// (actor_event_bus.rs and actor_event_bus_mappings.rs in
// crates/actor/kernel/src/kernel/event/, #2454).
//
// `actor_event_bus_order`, `event_bus_classification` and `event_bus_cleanup`
// take a call of the bus, and the end of a subscriber, as one step each. Here
// both have their steps in between, and the steps of the two threads mix.
//
// The subscriptions are one immutable state. A thread computes the next state
// from the one it saw last and swaps it in, unless another thread was first:
// then it reads the new state and computes again.
//
// Pekko v2.0.0, in actor/src/main/scala/org/apache/pekko/event/:
//   EventBus.scala:277-300, the immutable mappings in an `AtomicReference`.
//   EventBus.scala:309-330, `associate`: `mappings.get` (:310), the next state
//     (:314, :322), `compareAndSet` (:316, :326), and again after a lost race
//     (:317, :327).
//   EventBus.scala:366-383, `dissociate(monitored, monitor)`: the same.
//   EventBus.scala:332-364, `dissociate(actor)`, called for a subscriber that
//     has terminated (ActorClassificationUnsubscriber.scala:66-72).
//   EventBus.scala:395-400, `publish`: one `mappings.get`, then a `tell` for
//     each subscriber of that state.
//   ActorClassificationUnsubscriber.scala:44-50, `Register`: the log line, then
//     `context.watch`. That does nothing for a subscriber that is watched already
//     (actor/dungeon/DeathWatch.scala:36-49), and also reports one that ended
//     before. So the end is logged after the registration.
//
// Changed on purpose, with the reason:
//   - A lock guards the pointer to the current state. Pekko has none here. A
//     Rust pointer that counts its holders cannot be read and counted in one
//     atomic step, and the kernel also runs on targets without an atomic
//     swap. A section only copies or replaces the pointer, so `Read` stands
//     for `mappings.get` and `Swap` for `compareAndSet`. A thread that finds
//     the lock held waits.
//   - Each thread keeps the state it saw last (`seen`) and takes the lock to
//     read only when the current state lies at another address. The bus is used
//     by one thread at a time, so most calls find their state current, and
//     `publish` costs one atomic load. An address may be used again once no one
//     holds the state that lay there, so `address` is part of the state here.
//   - The end of a subscriber is told on the thread on which it stops
//     (`tells`), and not by a message to an unsubscriber actor. The bus works
//     without an actor of its own. The two threads race in the same way: the
//     unsubscriber, too, swaps the mappings while others use the bus.
//   - The bus itself logs the registration and then watches the subscriber
//     (`watches`), in a second swap unless it is watched already. From that swap
//     on the callback finds the subscriber. The bus then asks whether it has
//     ended already, because `context.watch` sends `Terminated` in that case.
//     The question is in the step of the swap: an end that comes between the two
//     is found by both, as one is that comes just before the swap.
//   - Pekko's unsubscriber publishes all lines, in the order of the sequence
//     numbers. Here each thread publishes the lines of its own change after its
//     swap, so the lines of two threads may mix (#2524). The end of a
//     subscriber that was not watched before is logged after its registration.
//   - A subscriber that ends leaves all its classifiers in one swap. Pekko
//     swaps once for each (:343-357), and a publisher may see the states in
//     between. A publisher here sees the first or the last of them.
//
// One classifier is enough here, because a swap replaces the whole state,
// whatever is in it. A subscriber that is watched and is not a member has a
// subscription to another classifier. What an operation does to several
// classifiers, to the watches and to the sequence numbers is in
// `actor_event_bus_order.qnt`. The classifier is not among its own subscribers
// here. When it is, Pekko refuses others (EventBus.scala:319-320) and the bus
// does not yet (#2523).
//
// Rust-specific transitions:
//   (1) in-flight: a thread holds a next state that is not in the table yet, or
//       a state that is no longer in it. The other thread meets both.
//   (2) unwound before completion: no code of a user runs between the start of
//       a change and its swap, so nothing unwinds there. What a call did
//       before a log line or a `tell` stays done. A listener that panics at the
//       line of a registration starts no watch and ends none. In Pekko the
//       exception fails the unsubscriber before `context.watch`, and a restart
//       keeps the watches (actor/ActorCell.scala:737-740). Here the panic goes to
//       the caller of `subscribe`, because the bus has no unsubscriber (#2524).
//   (3) callback re-entry: a log line runs the listener on the thread that
//       logs, and the listener may stop a subscriber. That is `ends` and
//       `tells` while the bus stands at `logs`.
module actor_event_bus_swap {
  type Table = { address: int, members: Set[int], watched: Set[int] }

  type Thread = {
    at: str,
    // What the thread was asked to do, and for whom.
    call: str,
    subscriber: int,
    // The change it makes now, and what its next section of the lock does.
    change: str,
    section: str,
    // The state it saw last, and the one it swaps in.
    seen: Table,
    next: Table,
  }

  // What a user sees of a step: the call that ended in it with its answer, the
  // ends that it logged, and who got an event.
  type Outcome = { finished: str, answer: bool, reported: Set[int], delivered: Set[int] }

  type Move = { thread: Thread, outcome: Outcome }

  pure val Subscribers = Set(1, 2)

  // The thread that uses the bus, and the one that is told an end.
  pure val Bus = "bus"
  pure val Callback = "callback"
  pure val Threads = Set(Bus, Callback)

  // Where a thread stands.
  pure val Idle = "idle"
  pure val Lock = "lock"
  pure val Waits = "waits"
  pure val Inside = "inside"
  // In a listener of the line that tells a registration.
  pure val Logs = "logs"

  // The calls, and the end of a subscriber told to the callback.
  pure val Subscribe = "subscribe"
  pure val Unsubscribe = "unsubscribe"
  pure val Publish = "publish"
  pure val Told = "told"
  pure val Calls = Set(Subscribe, Unsubscribe, Publish)

  // The changes of actor_event_bus_mappings.rs.
  pure val Associate = "associate"
  pure val Watch = "watch"
  pure val Dissociate = "dissociate_pair"
  pure val Terminate = "terminate"
  pure val NoChange = ""

  pure val Read = "read"
  pure val Swap = "swap"
  pure val NoSection = ""

  // Two threads hold at most two states each, next to the current one.
  pure val Addresses = 0.to(4)
  pure val NoTable: Table = { address: -1, members: Set(), watched: Set() }
  pure val NoOne = 0

  pure val Nothing: Outcome = { finished: "", answer: false, reported: Set(), delivered: Set() }

  var table: Table
  var threads: str -> Thread
  // Who has ended, and whose end the callback has not been told.
  var ended: Set[int]
  var untold: Set[int]
  var outcome: Outcome
  // For the invariants only: whom the calls so far want in the table, who was
  // watched when the last call began, and the table before the last step.
  var wanted: Set[int]
  var watchedAtCall: Set[int]
  var before: Table

  pure def idleThread(seen: Table): Thread = {
    at: Idle, call: "", subscriber: NoOne, change: NoChange, section: NoSection, seen: seen, next: NoTable,
  }

  // Between two calls: the bus saw the state `seen` last, and `gone` ended long
  // ago.
  action initWith(current: Table, seen: Table, gone: Set[int]): bool = all {
    table' = current,
    threads' = Map(Bus -> idleThread(seen), Callback -> idleThread(NoTable)),
    ended' = gone,
    untold' = Set(),
    outcome' = Nothing,
    wanted' = current.members,
    watchedAtCall' = current.watched,
    before' = current,
  }

  // `elsewhere` are watched for another classifier.
  action init = {
    nondet members = Subscribers.powerset().oneOf()
    nondet elsewhere = Subscribers.powerset().oneOf()
    nondet older = Subscribers.powerset().oneOf()
    nondet stale = Set(true, false).oneOf()
    nondet gone = Subscribers.powerset().oneOf()
    val away = gone.exclude(members)
    val current = { address: 0, members: members, watched: members.union(elsewhere.exclude(away)) }
    initWith(current, if (stale) { address: 1, members: older, watched: older } else current, away)
  }

  pure def finishes(t: Thread, answer: bool, reported: Set[int], delivered: Set[int]): Move = {
    thread: { ...t, at: Idle, change: NoChange, section: NoSection, next: NoTable,
              seen: if (t.call == Told) NoTable else t.seen },
    outcome: { finished: t.call, answer: answer, reported: reported, delivered: delivered },
  }

  pure def goesToTheLock(t: Thread, section: str, nextTable: Table): Move = {
    thread: { ...t, at: Lock, section: section, next: nextTable },
    outcome: Nothing,
  }

  pure def changesNothing(t: Thread): bool =
    if (t.change == Associate) t.seen.members.contains(t.subscriber)
    else if (t.change == Watch) t.seen.watched.contains(t.subscriber)
    else if (t.change == Dissociate) not(t.seen.members.contains(t.subscriber))
    else (t.change == Terminate and not(t.seen.watched.contains(t.subscriber)))

  // The change of the thread, on the state that it has seen. A registration
  // leaves the watches as they are.
  pure def follows(t: Thread, address: int): Table = {
    val s = Set(t.subscriber)
    if (t.change == Associate) { ...t.seen, address: address, members: t.seen.members.union(s) }
    else if (t.change == Watch) { ...t.seen, address: address, watched: t.seen.watched.union(s) }
    else { address: address, members: t.seen.members.exclude(s), watched: t.seen.watched.exclude(s) }
  }

  // The thread computes its next state, which will lie at `address`. A change
  // that changes nothing ends the call. The answer is `false` when that is the
  // change that the call asked for.
  pure def computes(t: Thread, address: int): Move =
    if (t.call == Publish) finishes(t, true, Set(), t.seen.members)
    else if (changesNothing(t)) finishes(t, not(Set(Associate, Dissociate).contains(t.change)), Set(), Set())
    else goesToTheLock(t, Swap, follows(t, address))

  // `refresh`: a thread whose state is still the current one goes on without
  // the lock.
  pure def refreshes(t: Thread, current: Table, address: int): Move =
    if (t.seen.address == current.address) computes(t, address) else goesToTheLock(t, Read, NoTable)

  // The swap took place. A registration is logged next. After the watch the bus
  // asks whether the subscriber is among those who have ended, and takes it out
  // again if so.
  pure def hasSwapped(t: Thread, gone: Set[int], address: int): Move = {
    val now = { ...t, seen: t.next, next: NoTable }
    if (t.change == Associate) {
      thread: { ...now, at: Logs, section: NoSection },
      outcome: Nothing,
    }
    else if (t.change == Watch and gone.contains(t.subscriber)) computes({ ...now, change: Terminate }, address)
    else finishes(now, true, if (t.change == Terminate) Set(t.subscriber) else Set(), Set())
  }

  action moves(name: str, move: Move, now: Table): bool = all {
    table' = now,
    threads' = threads.set(name, move.thread),
    outcome' = move.outcome,
    before' = table,
  }

  action othersStay: bool = all {
    ended' = ended,
    untold' = untold,
    wanted' = wanted,
    watchedAtCall' = watchedAtCall,
  }

  // An address at which no state lies that anyone holds.
  def isFree(address: int): bool = and {
    address != table.address,
    Threads.forall(name => threads.get(name).seen.address != address),
    Threads.forall(name => threads.get(name).next.address != address),
  }

  // `subscribe`, `unsubscribe` or `publish` is called on the bus.
  action calls(call: str, s: int, address: int): bool = {
    val t = { ...threads.get(Bus), call: call, subscriber: if (call == Publish) NoOne else s,
              change: if (call == Subscribe) Associate else if (call == Unsubscribe) Dissociate else NoChange }
    all {
      threads.get(Bus).at == Idle,
      isFree(address),
      moves(Bus, refreshes(t, table, address), table),
      ended' = ended,
      untold' = untold,
      wanted' = if (call == Subscribe) wanted.union(Set(s))
                else if (call == Unsubscribe) wanted.exclude(Set(s))
                else wanted,
      watchedAtCall' = table.watched,
    }
  }

  // The subscriber stops. From now on it answers that it has ended.
  action ends(s: int): bool = all {
    not(ended.contains(s)),
    moves(Bus, { thread: threads.get(Bus), outcome: Nothing }, table),
    ended' = ended.union(Set(s)),
    untold' = untold.union(Set(s)),
    wanted' = wanted,
    watchedAtCall' = watchedAtCall,
  }

  // The callback is told the end. Ends are told one at a time.
  action tells(s: int): bool = all {
    threads.get(Callback).at == Idle,
    untold.contains(s),
    moves(Callback, goesToTheLock({ ...threads.get(Callback), call: Told, subscriber: s, change: Terminate }, Read,
      NoTable), table),
    ended' = ended,
    untold' = untold.exclude(Set(s)),
    wanted' = wanted,
    watchedAtCall' = watchedAtCall,
  }

  def isHeld: bool = Threads.exists(name => threads.get(name).at == Inside)

  // The lock is free and may let the thread in.
  def mayEnter(name: str): bool = and {
    threads.get(name).at == Lock or threads.get(name).at == Waits,
    not(isHeld),
  }

  action enters(name: str): bool = all {
    mayEnter(name),
    moves(name, { thread: { ...threads.get(name), at: Inside }, outcome: Nothing }, table),
    othersStay,
  }

  action findsItHeld(name: str): bool = all {
    threads.get(name).at == Lock,
    isHeld,
    moves(name, { thread: { ...threads.get(name), at: Waits }, outcome: Nothing }, table),
    othersStay,
  }

  // The section runs, the lock goes, and the thread runs on to its next stop.
  // Its next state, if it makes one, lies at `address`.
  action runsTheSection(name: str, address: int): bool = {
    val t = threads.get(name)
    all {
      if (t.section == Read) moves(name, computes({ ...t, seen: table }, address), table)
      else if (t.seen.address == table.address) moves(name, hasSwapped(t, ended, address), t.next)
      else moves(name, goesToTheLock(t, Read, NoTable), table),
      othersStay,
    }
  }

  // A thread that meets nobody in the lock may come in and leave in one step.
  // That leads to no new state, and a check with a bound on the steps gets
  // further with it. The seen state is held, so its address is not free.
  action leaves(name: str, address: int): bool = all {
    threads.get(name).at == Inside or mayEnter(name),
    isFree(address),
    runsTheSection(name, address),
  }

  // The line of the registration is out, and the bus goes on to watch the
  // subscriber.
  action watches(address: int): bool = all {
    threads.get(Bus).at == Logs,
    isFree(address),
    moves(Bus, refreshes({ ...threads.get(Bus), change: Watch }, table, address), table),
    othersStay,
  }

  action step = {
    nondet name = Threads.oneOf()
    nondet s = Subscribers.oneOf()
    nondet call = Calls.oneOf()
    nondet address = Addresses.filter(a => isFree(a)).oneOf()
    any {
      calls(call, s, address),
      ends(s),
      tells(s),
      enters(name),
      findsItHeld(name),
      leaves(name, address),
      watches(address),
    }
  }

  // A call that has returned has done what it says, whatever the other thread
  // did meanwhile: no live subscriber is lost, and no one comes back.
  val callsTakeEffect = Subscribers.forall(s =>
    (threads.get(Bus).at == Idle or threads.get(Bus).subscriber != s) implies and {
      (wanted.contains(s) and not(ended.contains(s))) implies table.members.contains(s),
      table.members.contains(s) implies wanted.contains(s),
    })

  // The bus is adding the subscriber, or is about to watch it.
  def isRegistering(s: int): bool =
    threads.get(Bus).subscriber == s and Set(Associate, Watch).contains(threads.get(Bus).change)

  // The end of everyone in the table will be told to the callback.
  val membersAreWatched = table.members.forall(s => table.watched.contains(s) or isRegistering(s))

  // A subscriber that has ended stays only while someone is left who takes it
  // out.
  val endsTakeEffect = table.members.union(table.watched).intersect(ended).forall(s => or {
    untold.contains(s),
    isRegistering(s),
    Threads.exists(name => threads.get(name).subscriber == s and threads.get(name).change == Terminate),
  })

  // The swap that ends the watch logs the end, and nothing else does. So an end
  // is logged once for each time that the subscriber was watched.
  val endsAreLoggedOnce = outcome.reported.forall(s => and {
    before.watched.contains(s),
    not(table.watched.contains(s)),
    not(table.members.contains(s)),
  })

  // While the registration of a subscriber that was not watched before is being
  // logged, nobody takes it out, so nobody logs its end first.
  val registrationsAreLoggedFirst = {
    val s = threads.get(Bus).subscriber
    and { threads.get(Bus).at == Logs, not(watchedAtCall.contains(s)) } implies table.members.contains(s)
  }

  // An event reaches the subscribers of the current state. One whose end was
  // told before the call is not among them.
  val eventsReachTheCurrentMembers =
    (outcome.finished == Publish) implies (outcome.delivered == table.members)

  // `subscribe` and `unsubscribe` answer whether they changed the table.
  val answersAreTrue = {
    val s = threads.get(Bus).subscriber
    and {
      (outcome.finished == Subscribe and not(outcome.answer)) implies table.members.contains(s),
      (outcome.finished == Unsubscribe) implies
        (not(table.members.contains(s)) and (outcome.answer iff before.members.contains(s))),
    }
  }

  // The address alone tells a thread whether the state it saw is current.
  val sameAddressSameState = Threads.forall(name =>
    (threads.get(name).seen.address == table.address) implies (threads.get(name).seen == table))

  val invariant = all {
    callsTakeEffect,
    membersAreWatched,
    endsTakeEffect,
    endsAreLoggedOnce,
    registrationsAreLoggedFirst,
    eventsReachTheCurrentMembers,
    answersAreTrue,
    sameAddressSameState,
  }

  // The table holds `members`, which are watched, and the bus has seen that
  // state.
  action startsWith(members: Set[int], gone: Set[int]): bool = {
    val current = { address: 0, members: members, watched: members }
    initWith(current, current, gone)
  }

  // The callback reads the table, takes `s` out and is done.
  action takesOut(s: int, address: int): bool =
    tells(s).then(leaves(Callback, address)).then(leaves(Callback, address + 1))

  // A subscriber stops while the bus adds another one. The bus loses the race,
  // reads the new state and adds its subscriber to that one.
  run aStopAndASubscribeBothTakeEffectTest =
    startsWith(Set(1), Set())
      .then(calls(Subscribe, 2, 1))
      .then(ends(1))
      .then(takesOut(1, 2))
      .then(all { assert(table.members == Set() and outcome.reported == Set(1)), enters(Bus) })
      .then(leaves(Bus, 3))
      .then(all { assert(threads.get(Bus).section == Read), enters(Bus) })
      .then(leaves(Bus, 1))
      .then(leaves(Bus, 0))
      .then(watches(0))
      .then(leaves(Bus, 2))
      .expect(and { table.watched == Set(2), outcome.finished == Subscribe, outcome.answer, invariant })

  // A thread that finds the lock held waits, and then goes on.
  run aHeldLockIsWaitedForTest =
    startsWith(Set(1), Set())
      .then(ends(1))
      .then(tells(1))
      .then(enters(Callback))
      .then(calls(Unsubscribe, 1, 1))
      .then(findsItHeld(Bus))
      .then(leaves(Callback, 2))
      .then(enters(Bus))
      .then(leaves(Bus, 3))
      .expect(and { table.members == Set(), outcome.finished == Unsubscribe, outcome.answer, invariant })

  // The other way round: the callback has seen the subscriber, but a call took
  // it out first. The callback finds nothing left to do and logs nothing.
  run anUnsubscribeWinsAgainstTheEndTest =
    startsWith(Set(1), Set())
      .then(ends(1))
      .then(tells(1))
      .then(leaves(Callback, 1))
      .then(calls(Unsubscribe, 1, 2))
      .then(leaves(Bus, 3))
      .then(leaves(Callback, 3))
      .then(leaves(Callback, 3))
      .expect(and { outcome.finished == Told, outcome.reported == Set(), table.members == Set(), invariant })

  // The end was told before the subscription, so only the question finds it.
  run aSubscriberThatEndedBeforeLeavesTest =
    startsWith(Set(), Set(1))
      .then(calls(Subscribe, 1, 1))
      .then(leaves(Bus, 2))
      .then(all { assert(table.members == Set(1)), watches(2) })
      .then(leaves(Bus, 3))
      .then(all { assert(table.watched == Set(1)), leaves(Bus, 0) })
      .expect(and { table.members == Set(), outcome.reported == Set(1), outcome.answer, invariant })

  // The end is told while the registration is being logged. The callback leaves
  // it to the bus, which logs the end after the registration.
  run anEndDuringTheRegistrationIsLoggedAfterItTest =
    startsWith(Set(), Set())
      .then(calls(Subscribe, 1, 1))
      .then(leaves(Bus, 2))
      .then(all { assert(threads.get(Bus).at == Logs), ends(1) })
      .then(tells(1))
      .then(leaves(Callback, 2))
      .then(all { assert(outcome.finished == Told and outcome.reported == Set()), watches(2) })
      .then(leaves(Bus, 3))
      .then(leaves(Bus, 0))
      .expect(and { outcome.finished == Subscribe, outcome.reported == Set(1), table.members == Set(), invariant })

  // Subscriber 1 has a subscription to another classifier, and the registration
  // of its second one is being logged.
  action registersAgain: bool = {
    val current = { address: 0, members: Set(), watched: Set(1) }
    initWith(current, current, Set()).then(calls(Subscribe, 1, 1)).then(leaves(Bus, 2))
  }

  // The watch stays, and the bus starts no second one.
  run aSecondRegistrationKeepsTheWatchTest =
    registersAgain
      .then(all { assert(threads.get(Bus).at == Logs and table.watched == Set(1)), watches(2) })
      .expect(and { outcome.finished == Subscribe, outcome.answer, table.members == Set(1), invariant })

  // The callback finds the subscriber during its second registration, and takes
  // it out at once. The bus finds the end again after its own watch.
  run anEndDuringASecondRegistrationTakesEffectAtOnceTest =
    registersAgain
      .then(ends(1))
      .then(takesOut(1, 2))
      .then(all { assert(outcome.reported == Set(1) and table.members == Set()), watches(0) })
      .then(leaves(Bus, 0))
      .then(leaves(Bus, 1))
      .then(leaves(Bus, 3))
      .expect(and { outcome.finished == Subscribe, outcome.reported == Set(1), table.watched == Set(), invariant })

  // The question of the bus and the callback both find the end, and one of them
  // logs it.
  run anEndFoundTwiceIsLoggedOnceTest =
    startsWith(Set(), Set())
      .then(calls(Subscribe, 1, 1))
      .then(leaves(Bus, 2))
      .then(watches(2))
      .then(ends(1))
      .then(leaves(Bus, 3))
      .then(takesOut(1, 0))
      .then(all { assert(outcome.reported == Set(1)), leaves(Bus, 4) })
      .then(leaves(Bus, 4))
      .expect(and { outcome.finished == Subscribe, outcome.answer, outcome.reported == Set(), invariant })

  // A publish finds the state that it saw replaced, and reads the new one.
  run anEventDoesNotReachTheEndedTest =
    startsWith(Set(1, 2), Set())
      .then(ends(1))
      .then(takesOut(1, 1))
      .then(calls(Publish, 1, 3))
      .then(all { assert(outcome.finished == ""), leaves(Bus, 3) })
      .expect(and { outcome.finished == Publish, outcome.delivered == Set(2), invariant })

  // Negative-control bug actions (#1876, not wired into `step`).

  // The bus before this change: a thread that finds the lock held panics.
  action findsItHeldBugGivesUp(name: str): bool = all {
    threads.get(name).at == Lock,
    isHeld,
    moves(name, finishes(threads.get(name), false, Set(), Set()), table),
    othersStay,
  }

  // The thread is in the section of its swap, and has or has not lost the race.
  def isAtItsSwap(name: str, lost: bool): bool = and {
    threads.get(name).at == Inside,
    threads.get(name).section == Swap,
    (threads.get(name).seen.address != table.address) == lost,
  }

  // The swap does not look at what it replaces.
  action leavesBugSwapsBlindly(name: str): bool = all {
    isAtItsSwap(name, true),
    moves(name, hasSwapped(threads.get(name), Set(), 0), threads.get(name).next),
    othersStay,
  }

  // After a lost race the thread tries again with the state it computed first.
  action leavesBugKeepsItsNextState(name: str): bool = all {
    isAtItsSwap(name, true),
    moves(name, goesToTheLock({ ...threads.get(name), seen: table }, Swap, threads.get(name).next), table),
    othersStay,
  }

  // The log line of an end comes from a race that was lost.
  action leavesBugLogsALostRace(name: str): bool = {
    val t = threads.get(name)
    all {
      isAtItsSwap(name, true),
      t.change == Terminate,
      moves(name, { ...goesToTheLock(t, Read, NoTable), outcome: { ...Nothing, reported: Set(t.subscriber) } }, table),
      othersStay,
    }
  }

  // A call that lost the race answers as if it had won.
  action leavesBugAnswersForALostRace(name: str): bool = all {
    isAtItsSwap(name, true),
    moves(name, finishes(threads.get(name), true, Set(), Set()), table),
    othersStay,
  }

  // The new subscriber is watched before its registration is logged.
  action leavesBugWatchesAtOnce(address: int): bool = {
    val t = threads.get(Bus)
    val watched = { ...t.next, watched: t.next.watched.union(Set(t.subscriber)) }
    all {
      isAtItsSwap(Bus, false),
      t.change == Associate,
      moves(Bus, hasSwapped({ ...t, next: watched }, Set(), address), watched),
      othersStay,
    }
  }

  // After the watch the bus takes `gone` for those who have ended.
  action leavesBugAsksWrongly(gone: Set[int], address: int): bool = {
    val t = threads.get(Bus)
    all {
      isAtItsSwap(Bus, false),
      t.change == Watch,
      isFree(address),
      moves(Bus, hasSwapped(t, gone, address), t.next),
      othersStay,
    }
  }

  // `publish` delivers to the subscribers of the state it saw last.
  action publishesBugWithoutLooking: bool = all {
    threads.get(Bus).at == Idle,
    moves(Bus, finishes({ ...threads.get(Bus), call: Publish, subscriber: NoOne }, true, Set(),
      threads.get(Bus).seen.members), table),
    othersStay,
  }

  // Negative controls (#1876): broken transitions must violate `invariant`.

  // The callback gives up, and the subscriber that has ended stays for ever.
  run bugTheCallbackGivesUpTest =
    startsWith(Set(1), Set())
      .then(calls(Subscribe, 2, 1))
      .then(enters(Bus))
      .then(ends(1))
      .then(tells(1))
      .then(findsItHeldBugGivesUp(Callback))
      .expect(not(endsTakeEffect) and not(invariant))

  // The bus gives up, and its call does nothing.
  run bugTheBusGivesUpTest =
    startsWith(Set(1), Set())
      .then(ends(1))
      .then(tells(1))
      .then(enters(Callback))
      .then(calls(Subscribe, 2, 1))
      .then(findsItHeldBugGivesUp(Bus))
      .expect(not(callsTakeEffect) and not(invariant))

  // The callback has seen the table before the bus adds a subscriber.
  action theCallbackIsBehind: bool =
    startsWith(Set(1), Set())
      .then(ends(1))
      .then(tells(1))
      .then(leaves(Callback, 1))
      .then(calls(Subscribe, 2, 2))
      .then(leaves(Bus, 3))

  // The callback puts back a table without the subscriber that the bus added.
  run bugASubscriptionIsLostTest =
    theCallbackIsBehind
      .then(watches(3))
      .then(leaves(Bus, 4))
      .then(enters(Callback))
      .then(leavesBugSwapsBlindly(Callback))
      .expect(not(callsTakeEffect) and not(invariant))

  // The same with a retry that does not compute again.
  run bugARetryLosesASubscriptionTest =
    theCallbackIsBehind
      .then(watches(3))
      .then(leaves(Bus, 4))
      .then(enters(Callback))
      .then(leavesBugKeepsItsNextState(Callback))
      .then(leaves(Callback, 4))
      .expect(not(callsTakeEffect) and not(invariant))

  // The callback reads the table while the registration is being logged, and
  // puts back one in which the new subscriber is not watched.
  run bugAWatchIsLostTest =
    startsWith(Set(1), Set())
      .then(calls(Subscribe, 2, 1))
      .then(leaves(Bus, 2))
      .then(ends(1))
      .then(tells(1))
      .then(leaves(Callback, 2))
      .then(watches(3))
      .then(leaves(Bus, 4))
      .then(enters(Callback))
      .then(leavesBugSwapsBlindly(Callback))
      .expect(not(membersAreWatched) and callsTakeEffect and not(invariant))

  // A call takes the subscriber out, and the callback logs its end anyway.
  run bugALostRaceIsLoggedTest =
    startsWith(Set(1), Set())
      .then(ends(1))
      .then(tells(1))
      .then(leaves(Callback, 1))
      .then(calls(Unsubscribe, 1, 2))
      .then(leaves(Bus, 3))
      .then(enters(Callback))
      .then(leavesBugLogsALostRace(Callback))
      .expect(not(endsAreLoggedOnce) and not(invariant))

  // The callback takes the subscriber out, and the call says that it did.
  run bugALostRaceAnswersTrueTest =
    startsWith(Set(1), Set())
      .then(ends(1))
      .then(tells(1))
      .then(leaves(Callback, 1))
      .then(calls(Unsubscribe, 1, 2))
      .then(leaves(Callback, 3))
      .then(enters(Bus))
      .then(leavesBugAnswersForALostRace(Bus))
      .expect(not(answersAreTrue) and callsTakeEffect and not(invariant))

  // The end takes the subscriber away while its registration is being logged.
  run bugTheEndIsLoggedFirstTest =
    startsWith(Set(), Set())
      .then(calls(Subscribe, 1, 1))
      .then(enters(Bus))
      .then(leavesBugWatchesAtOnce(2))
      .then(ends(1))
      .then(takesOut(1, 2))
      .expect(not(registrationsAreLoggedFirst) and not(invariant))

  // A subscriber whose end was told before it subscribed stays for ever.
  run bugNobodyAsksTest =
    startsWith(Set(), Set(1))
      .then(calls(Subscribe, 1, 1))
      .then(leaves(Bus, 2))
      .then(watches(2))
      .then(enters(Bus))
      .then(leavesBugAsksWrongly(Set(), 3))
      .expect(not(endsTakeEffect) and not(invariant))

  // A live subscriber leaves the table although `subscribe` answered `true`.
  run bugALiveSubscriberIsCalledEndedTest =
    startsWith(Set(), Set())
      .then(calls(Subscribe, 1, 1))
      .then(leaves(Bus, 2))
      .then(watches(2))
      .then(enters(Bus))
      .then(leavesBugAsksWrongly(Set(1), 3))
      .then(leaves(Bus, 0))
      .expect(not(callsTakeEffect) and not(invariant))

  // An event goes to a subscriber whose end was told before.
  run bugAnEventReachesTheEndedTest =
    startsWith(Set(1, 2), Set())
      .then(ends(1))
      .then(takesOut(1, 1))
      .then(publishesBugWithoutLooking)
      .expect(not(eventsReachTheCurrentMembers) and not(invariant))

  // The bus remembers an address and does not hold the state that lay there.
  // A later state comes to lie at the same address, and the bus takes the old
  // one for current.
  run bugAnAddressIsUsedAgainTest =
    startsWith(Set(1, 2), Set())
      .then(ends(1))
      .then(ends(2))
      .then(takesOut(1, 1))
      .then(tells(2))
      .then(all { mayEnter(Callback), runsTheSection(Callback, 0) })
      .then(leaves(Callback, 3))
      .then(all { assert(not(sameAddressSameState) and not(invariant)), calls(Publish, 1, 3) })
      .expect(not(eventsReachTheCurrentMembers) and not(invariant))
}
