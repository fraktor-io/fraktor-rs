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
// `invariant` is proved by induction (actor_event_bus_swap_induction, below): each
// step from a state in which it holds leads to one in which it holds. So it holds
// after any number of steps, and not only as far as a checker can follow them.
//
// Pekko v2.0.0, in actor/src/main/scala/org/apache/pekko/event/:
//   EventBus.scala:277-300, the immutable mappings in an `AtomicReference`.
//   EventBus.scala:309-330, `associate`: `mappings.get` (:310), the next state
//     (:314, :322), `compareAndSet` (:316, :326), and again after a lost race
//     (:317, :327).
//   EventBus.scala:332-364, `dissociate(actor)`: one swap that takes the actor
//     out as a classifier, when it is one (:333-341). Then one `mappings.get`
//     (:344), and one `dissociate(monitored, monitor)` for each classifier that
//     has the actor among its subscribers in that state (:345-356).
//   EventBus.scala:366-383, `dissociate(monitored, monitor)`: one swap that
//     takes the pair out, when it is there. Then the `Unregister` (:379).
//   EventBus.scala:395-400, `publish`: one `mappings.get`, then a `tell` for
//     each subscriber of that state.
//   ActorClassificationUnsubscriber.scala:44-50, `Register`: the log line, then
//     `context.watch`. That does nothing for a subscriber that is watched already
//     (actor/dungeon/DeathWatch.scala:36-49), and also reports one that ended
//     before. So the end is logged after the registration.
//   ActorClassificationUnsubscriber.scala:55-61, `Unregister`: the log line,
//     then `context.unwatch`, also when the subscriber has other pairs left.
//   ActorClassificationUnsubscriber.scala:66-72, `Terminated`: the log line,
//     then `dissociate(actor)`. The watch is gone by then
//     (actor/dungeon/DeathWatch.scala:100-114).
//   ActorClassificationUnsubscriber.scala:44, :52, :55, :63: a removed
//     classifier takes a number without a message, so the unsubscriber stashes
//     all later messages.
//
// Changed on purpose, with the reason:
//   - A lock guards the pointer to the current state. Pekko has none here. A
//     Rust pointer that counts its holders cannot be read and counted in one
//     atomic step, and the kernel also runs on targets without an atomic
//     swap. A section only copies or replaces the pointer, so `Read` stands
//     for `mappings.get` and `Swap` for `compareAndSet`. A thread that finds
//     the lock held waits. docs/pekko-differences/2454-event-bus-pointer-lock.yaml
//     says when the lock can go.
//   - Each thread keeps the state it saw last (`seen`) and takes the lock to
//     read only when the current state lies at another address. The bus is used
//     by one thread at a time, so most calls find their state current, and
//     `publish` costs one atomic load. An address may be used again once no one
//     holds the state that lay there, so `address` is part of the state here.
//   - The end of a subscriber is told on the thread on which it stops
//     (`tells`), and not by a message to an unsubscriber actor. The bus works
//     without an actor of its own. The two threads race in the same way: the
//     unsubscriber, too, swaps the mappings while others use the bus.
//   - The unsubscriber keeps its watches to itself. Here two threads change
//     them, so they lie in the state too, and a watch begins and ends in a swap
//     of its own, in the place of `context.watch` and `context.unwatch`.
//   - After the swap that begins a watch the bus asks whether the subscriber has
//     ended already, because `context.watch` sends `Terminated` in that case.
//     The question is in the step of the swap: an end that comes between the two
//     is found by both, as one is that comes just before the swap.
//   - The callback ends no watch after the lines of its removals. An
//     `Unregister` that follows `Terminated` does, and by the comment in :70-71
//     that can do no harm. It can when another thread subscribes the actor again
//     while the unsubscriber takes out its pairs: the new watch goes, or the
//     `Terminated` that it has brought (DeathWatch.scala:76, :83), and the new
//     pair stays for good. Here it goes, until one place does the work of the
//     unsubscriber (#2524).
//   - Pekko's unsubscriber publishes all lines, in the order of the sequence
//     numbers. Here each thread publishes the lines of its own changes, so the
//     lines of two threads may mix (#2524). The end of a subscriber that was not
//     watched before is logged after its registration. A call logs its removals
//     after the last of them, because they are messages to the unsubscriber in
//     Pekko, and a listener that fails there stops no removal.
//
// Actors 1 and 2 subscribe, and actors 2 and 3 classify. So actor 1 may have two
// subscriptions, and actor 2 leaves as a classifier too when it ends. No actor
// is its own classifier: Pekko then refuses other subscribers
// (EventBus.scala:319-320), and the bus does not yet (#2523). Pekko goes through
// the classifiers in the order of its map. The bus takes the order of
// `ActorRef::compare_to`, which is that of the numbers here (#2524).
//
// Assumed: an actor answers that it has ended before its end is told, so `ends`
// comes before `tells`. Not modelled: a function reference that has children
// answers so only after its end was told (#2598), and one that subscribes in
// between stays in the table.
//
// Rust-specific transitions:
//   (1) in-flight: a thread holds a next state that is not in the table yet, or
//       a state that is no longer in it. The other thread meets both.
//   (2) unwound before completion: no code of a user runs between the start of
//       a change and its swap, so nothing unwinds there. What a call did
//       before a log line or a `tell` stays done, and what comes after the line
//       is left out, as in the unsubscriber: a listener that panics at a
//       registration starts no watch, at a removal ends none, and at an end
//       leaves the pairs. In Pekko the exception fails the unsubscriber, and a
//       restart keeps the watches (actor/ActorCell.scala:737-740). Here the
//       panic goes to the caller, because the bus has no unsubscriber (#2524).
//   (3) callback re-entry: a log line runs the listener on the thread that
//       logs, and the listener may stop a subscriber. That is `ends` and
//       `tells` while the bus stands at a line.
module actor_event_bus_swap {
  // `pairs` holds (classifier, subscriber). `keys` are the classifiers whose
  // removal takes a sequence number, also those without a subscriber. Once one
  // was taken so, `blocked` holds: the unsubscriber stashes all messages, and
  // the keys are no longer kept.
  type Table = { address: int, pairs: Set[(int, int)], watched: Set[int], keys: Set[int], blocked: bool }

  type Thread = {
    at: str,
    // What the thread was asked to do, and the answer if it ended now.
    call: str,
    subscriber: int,
    classifier: int,
    answer: bool,
    // The change it makes now, and what its next section of the lock does.
    change: str,
    section: str,
    // The classifiers that the subscriber has yet to leave, and how many of the
    // removals are yet to be logged.
    left: Set[int],
    unregisters: int,
    // The state it saw last, and the one it swaps in.
    seen: Table,
    next: Table,
  }

  // What a user sees of a step: the call that ended in it with its answer, the
  // ends that it logged, and who got an event.
  type Outcome = { finished: str, answer: bool, reported: Set[int], delivered: Set[int] }

  type Move = { thread: Thread, outcome: Outcome }

  pure val Subscribers = Set(1, 2)
  pure val Classifiers = Set(2, 3)
  pure val Pairs = Set((2, 1), (3, 1), (3, 2))

  // The thread that uses the bus, and the one that is told an end.
  pure val Bus = "bus"
  pure val Callback = "callback"
  pure val Threads = Set(Bus, Callback)

  // Where a thread stands.
  pure val Idle = "idle"
  pure val Lock = "lock"
  pure val Waits = "waits"
  pure val Inside = "inside"
  // In a listener of the line that tells a registration, an end or a removal.
  pure val Registered = "registered"
  pure val Terminated = "terminated"
  pure val Unregistered = "unregistered"
  pure val Lines = Set(Registered, Terminated, Unregistered)

  // The calls, and the end of a subscriber told to the callback.
  pure val Subscribe = "subscribe"
  pure val Unsubscribe = "unsubscribe"
  pure val UnsubscribeAll = "unsubscribe_all"
  pure val Publish = "publish"
  pure val Told = "told"
  pure val Calls = Set(Subscribe, Unsubscribe, UnsubscribeAll, Publish)

  // The changes of actor_event_bus_mappings.rs. `End` and `Unwatch` are both
  // `unwatch`: the first begins what follows an end, and the second comes after
  // the line of a removal.
  pure val Associate = "associate"
  pure val Watch = "watch"
  pure val End = "end"
  pure val Unwatch = "unwatch"
  pure val DissociateClassifier = "dissociate_classifier"
  pure val DissociatePair = "dissociate_pair"
  pure val NoChange = ""

  pure val Read = "read"
  pure val Swap = "swap"
  pure val NoSection = ""

  // Two threads hold at most two states each, next to the current one.
  pure val Addresses = 0.to(4)
  pure val NoTable: Table = { address: -1, pairs: Set(), watched: Set(), keys: Set(), blocked: false }
  pure val NoOne = 0

  pure val Nothing: Outcome = { finished: "", answer: false, reported: Set(), delivered: Set() }

  var table: Table
  var threads: str -> Thread
  // Who has ended, and whose end the callback has not been told.
  var ended: Set[int]
  var untold: Set[int]
  var outcome: Outcome
  // For the invariants only: the pairs that the calls so far want in the table,
  // those that leave with the end of their subscriber, who was watched when the
  // last call began and before the last step, and the pairs that the bus has
  // changed in its call.
  var wanted: Set[(int, int)]
  var heard: Set[(int, int)]
  var watchedAtCall: Set[int]
  var watchedBefore: Set[int]
  var changed: Set[(int, int)]

  pure def classifiersIn(pairs: Set[(int, int)]): Set[int] = pairs.map(p => p._1)

  pure def classifiersOf(t: Table, s: int): Set[int] = t.pairs.filter(p => p._2 == s).map(p => p._1)

  pure def subscribersOf(t: Table, c: int): Set[int] = t.pairs.filter(p => p._1 == c).map(p => p._2)

  // The order of `ActorRef::compare_to`.
  pure def first(classifiers: Set[int]): int = if (classifiers.contains(2)) 2 else 3

  pure def idleThread(seen: Table): Thread = {
    at: Idle, call: "", subscriber: NoOne, classifier: NoOne, answer: false, change: NoChange, section: NoSection,
    left: Set(), unregisters: 0, seen: seen, next: NoTable,
  }

  // Between two calls: the bus saw the state `seen` last, and `gone` ended long
  // ago.
  action initWith(current: Table, seen: Table, gone: Set[int]): bool = all {
    table' = current,
    threads' = Map(Bus -> idleThread(seen), Callback -> idleThread(NoTable)),
    ended' = gone,
    untold' = Set(),
    outcome' = Nothing,
    wanted' = current.pairs,
    heard' = current.pairs.filter(p => current.watched.contains(p._2)),
    watchedAtCall' = current.watched,
    watchedBefore' = current.watched,
    changed' = Set(),
  }

  // Nobody hears of the end of `unheard`: a removal of another pair has ended the
  // watch, or the registration was stashed.
  action init = {
    nondet pairs = Pairs.powerset().oneOf()
    nondet unheard = Subscribers.powerset().oneOf()
    nondet blocked = Set(true, false).oneOf()
    nondet older = Pairs.powerset().oneOf()
    nondet stale = Set(true, false).oneOf()
    nondet gone = Subscribers.powerset().oneOf()
    val watched = pairs.map(p => p._2).exclude(unheard)
    val current = { address: 0, pairs: pairs, watched: watched, blocked: blocked,
                    keys: if (blocked) Set() else classifiersIn(if (stale) pairs.union(older) else pairs) }
    initWith(current, if (stale) { ...NoTable, address: 1, pairs: older } else current, gone.exclude(watched))
  }

  pure def finishes(t: Thread): Move = {
    thread: { ...t, at: Idle, change: NoChange, section: NoSection, next: NoTable,
              seen: if (t.call == Told) NoTable else t.seen },
    outcome: { ...Nothing, finished: t.call, answer: t.answer },
  }

  pure def goesToTheLock(t: Thread, section: str, nextTable: Table): Move = {
    thread: { ...t, at: Lock, section: section, next: nextTable },
    outcome: Nothing,
  }

  pure def logs(t: Thread, line: str): Move = {
    thread: { ...t, at: line, section: NoSection },
    outcome: Nothing,
  }

  // One line for each removal whose `Unregister` is not stashed. The call ends
  // after the last one.
  pure def logsRemovals(t: Thread): Move =
    if (t.unregisters == 0) finishes(t) else logs({ ...t, unregisters: t.unregisters - 1 }, Unregistered)

  // The change of the thread, on the state that it has seen. A registration
  // leaves the watches as they are.
  pure def follows(t: Thread, address: int): Table = {
    val s = t.subscriber
    val now = { ...t.seen, address: address }
    if (t.change == Associate)
      { ...now, pairs: now.pairs.union(Set((t.classifier, s))),
                keys: if (now.blocked) now.keys else now.keys.union(Set(t.classifier)) }
    else if (t.change == Watch) { ...now, watched: now.watched.union(Set(s)) }
    else if (t.change == End or t.change == Unwatch) { ...now, watched: now.watched.exclude(Set(s)) }
    else if (t.change == DissociateClassifier) {
      val blocks = now.blocked or now.keys.contains(s)
      { ...now, pairs: now.pairs.filter(p => p._1 != s), keys: if (blocks) Set() else now.keys, blocked: blocks }
    }
    else { ...now, pairs: now.pairs.exclude(Set((first(t.left), s))) }
  }

  pure def changesNothing(t: Thread): bool = {
    val s = t.subscriber
    if (t.change == Associate) t.seen.pairs.contains((t.classifier, s))
    else if (t.change == Watch) t.seen.watched.contains(s)
    else if (t.change == End or t.change == Unwatch) not(t.seen.watched.contains(s))
    else not(t.seen.keys.contains(s) or classifiersIn(t.seen.pairs).contains(s))
  }

  // The subscriber leaves the next of its classifiers. A pair that is no longer
  // there takes no swap. After the last one the removals are logged.
  pure def takesPairsOut(t: Thread, left: Set[int], address: int): Move = {
    val now = { ...t, change: DissociatePair, left: left.intersect(classifiersOf(t.seen, t.subscriber)) }
    if (now.left == Set()) logsRemovals(now) else goesToTheLock(now, Swap, follows(now, address))
  }

  // The thread computes its next state, which will lie at `address`. A change
  // that changes nothing takes no swap: the thread goes on with what follows it.
  pure def computes(t: Thread, address: int): Move =
    if (t.call == Publish) {
      val done = finishes(t)
      { ...done, outcome: { ...done.outcome, delivered: subscribersOf(t.seen, t.classifier) } }
    }
    else if (t.change == DissociatePair) takesPairsOut(t, t.left, address)
    else if (not(changesNothing(t))) goesToTheLock(t, Swap, follows(t, address))
    else if (t.change == DissociateClassifier) takesPairsOut(t, classifiersOf(t.seen, t.subscriber), address)
    else if (t.change == Unwatch) logsRemovals(t)
    else finishes(t)

  // `refresh`: a thread whose state is still the current one goes on without
  // the lock.
  pure def refreshes(t: Thread, current: Table, address: int): Move =
    if (t.seen.address == current.address) computes(t, address) else goesToTheLock(t, Read, NoTable)

  // The swap took place. After the watch the bus asks whether the subscriber is
  // among those who have ended, and carries out its end if so.
  pure def hasSwapped(t: Thread, gone: Set[int], address: int): Move = {
    val now = { ...t, seen: t.next, next: NoTable }
    if (t.change == Associate) {
      val added = { ...now, answer: true }
      if (now.seen.blocked) finishes(added) else logs(added, Registered)
    }
    else if (t.change == Watch) {
      if (gone.contains(t.subscriber)) computes({ ...now, change: End }, address) else finishes(now)
    }
    else if (t.change == End) { ...logs(now, Terminated), outcome: { ...Nothing, reported: Set(t.subscriber) } }
    else if (t.change == Unwatch) logsRemovals(now)
    else if (t.change == DissociateClassifier)
      takesPairsOut(now, classifiersOf(now.seen, t.subscriber), address)
    else {
      val unregisters = if (now.seen.blocked) t.unregisters else t.unregisters + 1
      takesPairsOut({ ...now, answer: true, unregisters: unregisters }, t.left.exclude(Set(first(t.left))), address)
    }
  }

  // The thread goes on after a line. A subscriber is watched once its
  // registration is logged, it leaves its classifiers once its end is, and the
  // removals of a call end its watch.
  pure def afterTheLine(t: Thread, current: Table, address: int): Move =
    if (t.at == Registered) refreshes({ ...t, change: Watch }, current, address)
    else if (t.at == Terminated) refreshes({ ...t, change: DissociateClassifier }, current, address)
    else if (t.call != Told) refreshes({ ...t, change: Unwatch }, current, address)
    else logsRemovals(t)

  // The thread stands at `t` now. The end of a subscriber is heard once the bus
  // logs that it is registered, and not after a call logs a removal. A
  // registration that is stashed changes nothing in that.
  def hearsOf(t: Thread, now: Table): Set[(int, int)] = {
    val added = now.pairs.exclude(table.pairs)
    if (t.at == Registered) now.pairs.filter(p => heard.contains(p) or p._2 == t.subscriber)
    else if (t.at == Unregistered and Set(Unsubscribe, UnsubscribeAll).contains(t.call))
      heard.filter(p => p._2 != t.subscriber)
    else now.pairs.filter(p => heard.contains(p) or (added.contains(p) and now.watched.contains(p._2)))
  }

  action moves(name: str, move: Move, now: Table): bool = {
    val sofar = if (threads.get(Bus).at == Idle) Set() else changed
    all {
      table' = now,
      threads' = threads.set(name, move.thread),
      outcome' = move.outcome,
      heard' = hearsOf(move.thread, now),
      watchedBefore' = table.watched,
      changed' = if (name == Bus) sofar.union(table.pairs.exclude(now.pairs)).union(now.pairs.exclude(table.pairs))
                 else changed,
    }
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

  // A call of the bus. `unsubscribe_all` is about the subscriber of the pair
  // only, and `publish` about the classifier.
  action calls(call: str, pair: (int, int), address: int): bool = {
    val c = if (call == UnsubscribeAll) NoOne else pair._1
    val s = if (call == Publish) NoOne else pair._2
    val t = { ...idleThread(threads.get(Bus).seen), call: call, subscriber: s, classifier: c,
              answer: call == UnsubscribeAll or call == Publish,
              change: if (call == Subscribe) Associate
                      else if (call == Unsubscribe) DissociatePair
                      else if (call == UnsubscribeAll) DissociateClassifier
                      else NoChange,
              left: if (call == Unsubscribe) Set(c) else Set() }
    all {
      threads.get(Bus).at == Idle,
      isFree(address),
      moves(Bus, refreshes(t, table, address), table),
      ended' = ended,
      untold' = untold,
      wanted' = if (call == Subscribe) wanted.union(Set(pair))
                else if (call == Unsubscribe) wanted.exclude(Set(pair))
                else if (call == UnsubscribeAll) wanted.filter(p => p._1 != s and p._2 != s)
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
  action tells(s: int): bool = {
    val t = { ...idleThread(NoTable), call: Told, subscriber: s, answer: true, change: End }
    all {
      threads.get(Callback).at == Idle,
      untold.contains(s),
      moves(Callback, goesToTheLock(t, Read, NoTable), table),
      ended' = ended,
      untold' = untold.exclude(Set(s)),
      wanted' = wanted,
      watchedAtCall' = watchedAtCall,
    }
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
  // That leads to no new state, and a trace of a given length gets further with
  // it. The seen state is held, so its address is not free.
  action leaves(name: str, address: int): bool = all {
    threads.get(name).at == Inside or mayEnter(name),
    isFree(address),
    runsTheSection(name, address),
  }

  // The line is out, and the thread runs on to its next stop.
  action runsOn(name: str, address: int): bool = all {
    Lines.contains(threads.get(name).at),
    moves(name, afterTheLine(threads.get(name), table, address), table),
    othersStay,
  }

  action goesOn(name: str, address: int): bool = all {
    isFree(address),
    runsOn(name, address),
  }

  action step = {
    nondet name = Threads.oneOf()
    nondet s = Subscribers.oneOf()
    nondet pair = Pairs.oneOf()
    nondet call = Calls.oneOf()
    nondet address = Addresses.filter(a => isFree(a)).oneOf()
    any {
      calls(call, pair, address),
      ends(s),
      tells(s),
      enters(name),
      findsItHeld(name),
      leaves(name, address),
      goesOn(name, address),
    }
  }

  // The thread has yet to take the pair out, or to see that it is gone.
  def takesOut(name: str, p: (int, int)): bool = {
    val t = threads.get(name)
    and {
      t.subscriber == p._2,
      or { t.at == Terminated, t.change == DissociateClassifier, t.change == DissociatePair and t.left.contains(p._1) },
    }
  }

  // The call has yet to add the pair, or to take it out.
  def callAdds(p: (int, int)): bool = {
    val t = threads.get(Bus)
    and { t.call == Subscribe, t.change == Associate, t.at != Registered, p == (t.classifier, t.subscriber) }
  }

  def callTakesOut(p: (int, int)): bool = {
    val t = threads.get(Bus)
    and {
      t.call == Unsubscribe or t.call == UnsubscribeAll,
      takesOut(Bus, p) or (t.change == DissociateClassifier and t.subscriber == p._1),
    }
  }

  // A call does what it says, whatever the other thread does meanwhile: no pair
  // of live actors is lost, and none comes back.
  val callsTakeEffect = Pairs.forall(p => and {
    table.pairs.contains(p) implies (wanted.contains(p) or callTakesOut(p)),
    wanted.contains(p) implies or {
      table.pairs.contains(p), ended.contains(p._1), ended.contains(p._2), callAdds(p),
    },
  })

  // The bus has logged the registration, or is about to.
  def isRegistering(s: int): bool =
    threads.get(Bus).subscriber == s and (threads.get(Bus).at == Registered or threads.get(Bus).change == Watch)

  // A pair whose end is heard is in the table. The end will find the subscriber
  // watched, or someone takes the pair out already.
  val membersAreWatched = heard.forall(p => and {
    table.pairs.contains(p),
    or {
      table.watched.contains(p._2),
      isRegistering(p._2),
      Threads.exists(name => takesOut(name, p)),
    },
  })

  // The watch of a subscriber that has ended stays only while someone is left
  // who ends it.
  val endsTakeEffect = table.watched.intersect(ended).forall(s => or {
    untold.contains(s),
    Threads.exists(name => and {
      threads.get(name).subscriber == s, threads.get(name).change == End, threads.get(name).at != Terminated,
    }),
  })

  // The swap that ends the watch logs the end, and nothing else does. So an end
  // is logged once for each time that the subscriber was watched.
  val endsAreLoggedOnce =
    outcome.reported.forall(s => watchedBefore.contains(s) and not(table.watched.contains(s)))

  // While the registration of a subscriber that was not watched before is being
  // logged, nobody logs its end.
  val registrationsAreLoggedFirst = {
    val s = threads.get(Bus).subscriber
    and { threads.get(Bus).at == Registered, not(watchedAtCall.contains(s)) } implies not(outcome.reported.contains(s))
  }

  // An event reaches the subscribers of the current state. One whose end was
  // told before the call is not among them.
  val eventsReachTheCurrentMembers = (outcome.finished == Publish) implies
    (outcome.delivered == subscribersOf(table, threads.get(Bus).classifier))

  // `subscribe` and `unsubscribe` answer whether they changed the table.
  val answersAreTrue = Set(Subscribe, Unsubscribe).contains(outcome.finished) implies
    (outcome.answer iff changed.contains((threads.get(Bus).classifier, threads.get(Bus).subscriber)))

  // The address alone tells a thread whether the state it saw is current.
  val sameAddressSameState = Threads.forall(name =>
    (threads.get(name).seen.address == table.address) implies (threads.get(name).seen == table))

  // The invariants up to here are what the bus promises. Those that follow say
  // where a thread may stand and how its states fit the table. The induction needs
  // them: a state that breaks one of them may lead to one that breaks a promise.

  pure def changesOf(call: str): Set[str] =
    if (call == Subscribe) Set(Associate, Watch, End, DissociateClassifier, DissociatePair, Unwatch)
    else if (call == Unsubscribe) Set(DissociatePair, Unwatch)
    else if (call == UnsubscribeAll) Set(DissociateClassifier, DissociatePair, Unwatch)
    else if (call == Told) Set(End, DissociateClassifier, DissociatePair)
    else Set(NoChange)

  // A swap changes something, and puts in what follows from the seen state.
  pure def swapsWhatFollows(t: Thread): bool = and {
    if (t.change == DissociatePair) and { t.left != Set(), t.left.subseteq(classifiersOf(t.seen, t.subscriber)) }
    else not(changesNothing(t)),
    t.next == follows(t, t.next.address),
    Addresses.contains(t.next.address),
  }

  // Each thread stands where its call can bring it.
  val threadsAreInPlace = Threads.forall(name => {
    val t = threads.get(name)
    and {
      if (t.at == Idle) t.change == NoChange
      else and {
        if (name == Bus) Calls.contains(t.call) else t.call == Told,
        changesOf(t.call).contains(t.change),
      },
      if (t.at == Lock or t.at == Waits or t.at == Inside) t.section == Read or t.section == Swap
      else t.section == NoSection,
      if (t.section == Swap) t.change != NoChange and swapsWhatFollows(t) else t.next == NoTable,
      t.at == Registered implies t.change == Associate,
      t.at == Terminated implies t.change == End,
      t.at == Unregistered implies t.left == Set() and (t.change == DissociatePair or t.change == Unwatch),
      // Only the removals of pairs leave something to remove, and lines to log. A
      // subscriber has two classifiers at most.
      t.change == DissociatePair or t.left == Set(),
      t.change == DissociatePair or t.change == Unwatch or t.unregisters == 0,
      t.unregisters + t.left.size() <= 2,
    }
  })

  // The call is about a pair of the model, and takes out only what is not wanted.
  val callsAreAboutTheirPair = {
    val t = threads.get(Bus)
    val pair = (t.classifier, t.subscriber)
    t.at != Idle implies and {
      t.call == Subscribe or t.call == Unsubscribe implies Pairs.contains(pair),
      t.call == UnsubscribeAll implies Subscribers.contains(t.subscriber),
      t.call == Subscribe implies wanted.contains(pair),
      t.call == Unsubscribe implies t.left.subseteq(Set(t.classifier)),
      Pairs.forall(p => callTakesOut(p) implies not(wanted.contains(p))),
      // The answer so far says whether the call has changed its pair.
      t.call == Subscribe or t.call == Unsubscribe implies (t.answer iff changed.contains(pair)),
      t.call == Subscribe and (t.change != Associate or t.at == Registered) implies t.answer,
    }
  }

  // Only the bus begins a watch, and does so after the line of the registration.
  val watchesBeginAfterTheLine = {
    val t = threads.get(Bus)
    and {
      t.change == Associate implies table.watched.subseteq(watchedAtCall),
      // The call has found that its subscriber has ended.
      t.call == Subscribe and Set(End, DissociateClassifier, DissociatePair, Unwatch).contains(t.change) implies and {
        ended.contains(t.subscriber),
        t.change == End and t.at != Terminated or not(table.watched.contains(t.subscriber)),
      },
      // The call has logged a removal, so nobody will hear of the end.
      and {
        t.call == Unsubscribe or t.call == UnsubscribeAll,
        t.at == Unregistered or t.change == Unwatch,
      } implies heard.forall(p => p._2 != t.subscriber),
    }
  }

  val endsAreToldOfTheEnded = and {
    untold.subseteq(ended),
    threads.get(Callback).at != Idle implies ended.contains(threads.get(Callback).subscriber),
  }

  // A state that is not in the table yet lies where no other one does.
  val nextStatesLieApart = and {
    Addresses.contains(table.address),
    Threads.forall(name => threads.get(name).section == Swap implies and {
      threads.get(name).next.address != table.address,
      Threads.exclude(Set(name)).forall(other => and {
        threads.get(other).seen.address != threads.get(name).next.address,
        threads.get(other).next.address != threads.get(name).next.address,
      }),
    }),
  }

  val invariant = all {
    callsTakeEffect,
    membersAreWatched,
    endsTakeEffect,
    endsAreLoggedOnce,
    registrationsAreLoggedFirst,
    eventsReachTheCurrentMembers,
    answersAreTrue,
    sameAddressSameState,
    threadsAreInPlace,
    callsAreAboutTheirPair,
    watchesBeginAfterTheLine,
    endsAreToldOfTheEnded,
    nextStatesLieApart,
  }

  // Any state, also one that no trace reaches. A thread that is to swap has a next
  // state that follows from the seen one, as `threadsAreInPlace` asks. `outcome`
  // and `watchedBefore` tell of the last step only, and no step reads them.
  action initAnywhere = {
    val bools = Set(true, false)
    val tables = Set(Bus, Callback, "table")
    nondet address = tables.setOfMaps(Addresses.union(Set(-1))).oneOf()
    nondet pairs = tables.setOfMaps(Pairs.powerset()).oneOf()
    nondet watched = tables.setOfMaps(Subscribers.powerset()).oneOf()
    nondet heldKeys = tables.setOfMaps(Classifiers.powerset()).oneOf()
    nondet blocked = tables.setOfMaps(bools).oneOf()
    nondet at = Threads.setOfMaps(Set(Idle, Lock, Waits, Inside).union(Lines)).oneOf()
    nondet call = Threads.setOfMaps(Calls.union(Set(Told, ""))).oneOf()
    nondet subscriber = Threads.setOfMaps(0.to(2)).oneOf()
    nondet classifier = Threads.setOfMaps(Set(0, 2, 3)).oneOf()
    nondet answer = Threads.setOfMaps(bools).oneOf()
    nondet change = Threads.setOfMaps(changesOf(Subscribe).union(Set(NoChange))).oneOf()
    nondet section = Threads.setOfMaps(Set(Read, Swap, NoSection)).oneOf()
    nondet left = Threads.setOfMaps(Classifiers.powerset()).oneOf()
    nondet unregisters = Threads.setOfMaps(0.to(2)).oneOf()
    nondet nextAddress = Threads.setOfMaps(Addresses).oneOf()
    nondet gone = Subscribers.powerset().oneOf()
    nondet goneUntold = Subscribers.powerset().oneOf()
    nondet wantedPairs = Pairs.powerset().oneOf()
    nondet heardPairs = Pairs.powerset().oneOf()
    nondet changedPairs = Pairs.powerset().oneOf()
    nondet watchedThen = Subscribers.powerset().oneOf()
    def tableOf(name: str): Table = {
      address: address.get(name), pairs: pairs.get(name), watched: watched.get(name), keys: heldKeys.get(name),
      blocked: blocked.get(name),
    }
    all {
      table' = tableOf("table"),
      threads' = Threads.mapBy(name => {
        val t = {
          at: at.get(name), call: call.get(name), subscriber: subscriber.get(name), classifier: classifier.get(name),
          answer: answer.get(name), change: change.get(name), section: section.get(name), left: left.get(name),
          unregisters: unregisters.get(name), seen: tableOf(name), next: NoTable,
        }
        { ...t, next: if (t.section == Swap) follows(t, nextAddress.get(name)) else NoTable }
      }),
      ended' = gone,
      untold' = goneUntold,
      outcome' = Nothing,
      wanted' = wantedPairs,
      heard' = heardPairs,
      watchedAtCall' = watchedThen,
      watchedBefore' = Set(),
      changed' = changedPairs,
    }
  }

  // `pairs` are in the table with all their subscribers watched, and the bus has
  // seen that state.
  action startsWith(pairs: Set[(int, int)], gone: Set[int]): bool = {
    val current = { address: 0, pairs: pairs, watched: pairs.map(p => p._2), keys: classifiersIn(pairs),
                    blocked: false }
    initWith(current, current, gone)
  }

  def anAddress: int = Addresses.filter(a => isFree(a)).fold(4, (low, a) => if (a < low) a else low)

  // The thread goes on from its line, or through the lock, to its next stop.
  action goes(name: str): bool =
    if (Lines.contains(threads.get(name).at)) goesOn(name, anAddress) else leaves(name, anAddress)

  action isCalled(call: str, pair: (int, int)): bool = calls(call, pair, anAddress)

  // A subscriber stops while the bus adds another one. The callback reads the
  // table, ends the watch, logs that, takes one pair out, logs that, and is done.
  // The bus loses the race, reads the new state and adds its subscriber to that
  // one.
  run aStopAndASubscribeBothTakeEffectTest =
    startsWith(Set((3, 1)), Set())
      .then(isCalled(Subscribe, (3, 2)))
      .then(ends(1))
      .then(tells(1))
      .then(5.reps(_ => goes(Callback)))
      .then(all { assert(outcome.finished == Told and table.pairs == Set()), goes(Bus) })
      .then(all { assert(threads.get(Bus).section == Read), goes(Bus) })
      .then(3.reps(_ => goes(Bus)))
      .expect(and { table.pairs == Set((3, 2)), table.watched == Set(2), outcome.finished == Subscribe, outcome.answer,
        invariant })

  // A thread that finds the lock held waits, and then goes on.
  run aHeldLockIsWaitedForTest =
    startsWith(Set((3, 1)), Set())
      .then(ends(1))
      .then(tells(1))
      .then(enters(Callback))
      .then(isCalled(Unsubscribe, (3, 1)))
      .then(findsItHeld(Bus))
      .then(goes(Callback))
      .then(enters(Bus))
      .then(3.reps(_ => goes(Bus)))
      .expect(and { table.pairs == Set(), outcome.finished == Unsubscribe, outcome.answer, invariant })

  // The other way round: the callback has seen the watch, but a call ended it
  // first. The callback finds nothing left to do and logs nothing.
  run anUnsubscribeWinsAgainstTheEndTest =
    startsWith(Set((3, 1)), Set())
      .then(ends(1))
      .then(tells(1))
      .then(goes(Callback))
      .then(isCalled(Unsubscribe, (3, 1)))
      .then(3.reps(_ => goes(Bus)))
      .then(all { assert(outcome.finished == Unsubscribe and table.watched == Set()), goes(Callback) })
      .then(goes(Callback))
      .expect(and { outcome.finished == Told, outcome.reported == Set(), table.pairs == Set(), invariant })

  // The end was told before the subscription, so only the question finds it.
  run aSubscriberThatEndedBeforeLeavesTest =
    startsWith(Set(), Set(1))
      .then(isCalled(Subscribe, (3, 1)))
      .then(goes(Bus))
      .then(all { assert(table.pairs == Set((3, 1)) and table.watched == Set()), 2.reps(_ => goes(Bus)) })
      .then(all { assert(table.watched == Set(1)), goes(Bus) })
      .then(all { assert(outcome.reported == Set(1) and table.watched == Set()), 3.reps(_ => goes(Bus)) })
      .expect(and { table.pairs == Set(), outcome.finished == Subscribe, outcome.answer, invariant })

  // The end is told while the registration is being logged. The callback leaves
  // it to the bus, which logs the end after the registration.
  run anEndDuringTheRegistrationIsLoggedAfterItTest =
    startsWith(Set(), Set())
      .then(isCalled(Subscribe, (3, 1)))
      .then(goes(Bus))
      .then(all { assert(threads.get(Bus).at == Registered), ends(1) })
      .then(tells(1))
      .then(goes(Callback))
      .then(all { assert(outcome.finished == Told and outcome.reported == Set()), 3.reps(_ => goes(Bus)) })
      .then(all { assert(outcome.reported == Set(1)), 3.reps(_ => goes(Bus)) })
      .expect(and { outcome.finished == Subscribe, outcome.answer, table.pairs == Set(), invariant })

  // Subscriber 1 has a subscription, and the registration of its second one is
  // being logged. The watch stays, and the bus starts no second one.
  run aSecondRegistrationKeepsTheWatchTest =
    startsWith(Set((2, 1)), Set())
      .then(isCalled(Subscribe, (3, 1)))
      .then(goes(Bus))
      .then(all { assert(threads.get(Bus).at == Registered and table.watched == Set(1)), goes(Bus) })
      .expect(and { outcome.finished == Subscribe, outcome.answer, table.pairs == Set((2, 1), (3, 1)), invariant })

  // The callback finds the subscriber during its second registration, and takes
  // it out at once. The bus finds the end again after its own watch.
  run anEndDuringASecondRegistrationTakesEffectAtOnceTest =
    startsWith(Set((2, 1)), Set())
      .then(isCalled(Subscribe, (3, 1)))
      .then(goes(Bus))
      .then(ends(1))
      .then(tells(1))
      .then(2.reps(_ => goes(Callback)))
      .then(all { assert(outcome.reported == Set(1)), 5.reps(_ => goes(Callback)) })
      .then(all { assert(outcome.finished == Told and table.pairs == Set()), 4.reps(_ => goes(Bus)) })
      .then(all { assert(outcome.reported == Set(1)), goes(Bus) })
      .expect(and { outcome.finished == Subscribe, table.watched == Set(), invariant })

  // The question of the bus and the callback both find the end, and one of them
  // logs it.
  run anEndFoundTwiceIsLoggedOnceTest =
    startsWith(Set(), Set())
      .then(isCalled(Subscribe, (3, 1)))
      .then(2.reps(_ => goes(Bus)))
      .then(ends(1))
      .then(goes(Bus))
      .then(tells(1))
      .then(2.reps(_ => goes(Callback)))
      .then(all { assert(outcome.reported == Set(1)), 2.reps(_ => goes(Bus)) })
      .then(all { assert(outcome.finished == Subscribe and outcome.answer), 3.reps(_ => goes(Callback)) })
      .expect(and { outcome.finished == Told, table.pairs == Set(), invariant })

  // A subscriber leaves one classifier in one swap. A publisher sees the states
  // in between, and the event for the other one becomes a dead letter.
  run anEndTakesOnePairAtATimeTest =
    startsWith(Set((2, 1), (3, 1)), Set())
      .then(ends(1))
      .then(tells(1))
      .then(3.reps(_ => goes(Callback)))
      .then(all { assert(table.pairs == Set((2, 1), (3, 1)) and table.watched == Set()), goes(Callback) })
      .then(all { assert(table.pairs == Set((3, 1))), isCalled(Publish, (3, 1)) })
      .then(goes(Bus))
      .then(all { assert(outcome.delivered == Set(1)), 3.reps(_ => goes(Callback)) })
      .expect(and { outcome.finished == Told, table.pairs == Set(), invariant })

  // An actor leaves as a classifier first. That takes a number without a
  // message, so its other removal is not logged.
  run anActorLeavesAsAClassifierFirstTest =
    startsWith(Set((2, 1), (3, 2)), Set())
      .then(ends(2))
      .then(tells(2))
      .then(4.reps(_ => goes(Callback)))
      .then(all { assert(table.pairs == Set((3, 2)) and table.blocked), goes(Callback) })
      .expect(and { outcome.finished == Told, table.pairs == Set(), table.watched == Set(1), invariant })

  // The new subscription is not in the list that the callback goes through. The
  // callback leaves its watch alone, so the bus finds the end.
  run aSubscriptionDuringTheRemovalsGoesTooTest =
    startsWith(Set((2, 1)), Set())
      .then(ends(1))
      .then(tells(1))
      .then(3.reps(_ => goes(Callback)))
      .then(isCalled(Subscribe, (3, 1)))
      .then(4.reps(_ => goes(Bus)))
      .then(all { assert(table.pairs == Set((2, 1), (3, 1)) and table.watched == Set(1)), 4.reps(_ => goes(Callback)) })
      .then(all { assert(outcome.finished == Told and table.pairs == Set((3, 1))), 3.reps(_ => goes(Bus)) })
      .then(all { assert(outcome.reported == Set(1)), 3.reps(_ => goes(Bus)) })
      .expect(and { outcome.finished == Subscribe, outcome.answer, table.pairs == Set(), invariant })

  // A call ends the watch after the line of its removal. As in Pekko that is so
  // with another subscription left, which then stays after the end.
  run aRemovalEndsTheWatchTest =
    startsWith(Set((2, 1), (3, 1)), Set())
      .then(isCalled(Unsubscribe, (3, 1)))
      .then(goes(Bus))
      .then(all { assert(threads.get(Bus).at == Unregistered and table.watched == Set(1)), 2.reps(_ => goes(Bus)) })
      .then(all { assert(outcome.finished == Unsubscribe and table.watched == Set()), ends(1) })
      .then(tells(1))
      .then(goes(Callback))
      .expect(and { outcome.finished == Told, table.pairs == Set((2, 1)), invariant })

  // A publish finds the state that it saw replaced, and reads the new one.
  run anEventDoesNotReachTheEndedTest =
    startsWith(Set((3, 1), (3, 2)), Set())
      .then(ends(1))
      .then(tells(1))
      .then(5.reps(_ => goes(Callback)))
      .then(isCalled(Publish, (3, 1)))
      .then(all { assert(outcome.finished == ""), goes(Bus) })
      .expect(and { outcome.finished == Publish, outcome.delivered == Set(2), invariant })

  // Negative-control bug actions (#1876, not wired into `step`).

  // The bus before this change: a thread that finds the lock held panics.
  action findsItHeldBugGivesUp(name: str): bool = all {
    threads.get(name).at == Lock,
    isHeld,
    moves(name, finishes({ ...threads.get(name), answer: false }), table),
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
    moves(name, hasSwapped(threads.get(name), Set(), anAddress), threads.get(name).next),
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
      t.change == End,
      moves(name, { ...goesToTheLock(t, Read, NoTable), outcome: { ...Nothing, reported: Set(t.subscriber) } }, table),
      othersStay,
    }
  }

  // A call that lost the race answers as if it had won.
  action leavesBugAnswersForALostRace(name: str): bool = all {
    isAtItsSwap(name, true),
    moves(name, finishes({ ...threads.get(name), answer: true }), table),
    othersStay,
  }

  // The new subscriber is watched before its registration is logged.
  action leavesBugWatchesAtOnce: bool = {
    val t = threads.get(Bus)
    val watched = { ...t.next, watched: t.next.watched.union(Set(t.subscriber)) }
    all {
      isAtItsSwap(Bus, false),
      t.change == Associate,
      moves(Bus, hasSwapped({ ...t, next: watched }, Set(), anAddress), watched),
      othersStay,
    }
  }

  // After the watch the bus takes `gone` for those who have ended.
  action leavesBugAsksWrongly(gone: Set[int]): bool = {
    val t = threads.get(Bus)
    all {
      isAtItsSwap(Bus, false),
      t.change == Watch,
      moves(Bus, hasSwapped(t, gone, anAddress), t.next),
      othersStay,
    }
  }

  // The callback takes the pairs out before it ends the watch.
  action tellsBugTakesThePairsFirst(s: int): bool = {
    val t = { ...idleThread(NoTable), call: Told, subscriber: s, answer: true, change: DissociateClassifier }
    all {
      untold.contains(s),
      moves(Callback, goesToTheLock(t, Read, NoTable), table),
      ended' = ended,
      untold' = untold.exclude(Set(s)),
      wanted' = wanted,
      watchedAtCall' = watchedAtCall,
    }
  }

  // The callback ends a watch after the line of a removal, as `Unregister` does.
  action goesOnBugEndsAWatch: bool = all {
    threads.get(Callback).at == Unregistered,
    moves(Callback, refreshes({ ...threads.get(Callback), change: Unwatch }, table, anAddress), table),
    othersStay,
  }

  // The callback goes through `list`, which it has from an older state.
  action goesOnBugKeepsAnOldList(list: Set[int]): bool = {
    val t = threads.get(Callback)
    all {
      t.at == Terminated,
      t.seen.address == table.address,
      moves(Callback, takesPairsOut(t, list, anAddress), table),
      othersStay,
    }
  }

  // `publish` delivers to the subscribers of the state it saw last.
  action publishesBugWithoutLooking(c: int): bool = {
    val t = threads.get(Bus)
    all {
      t.at == Idle,
      moves(Bus, computes({ ...idleThread(t.seen), call: Publish, classifier: c, answer: true }, anAddress), table),
      othersStay,
    }
  }

  // Negative controls (#1876): broken transitions must violate `invariant`.

  // The callback gives up, and the watch of the ended subscriber stays for ever.
  run bugTheCallbackGivesUpTest =
    startsWith(Set((3, 1)), Set())
      .then(isCalled(Subscribe, (3, 2)))
      .then(enters(Bus))
      .then(ends(1))
      .then(tells(1))
      .then(findsItHeldBugGivesUp(Callback))
      .expect(not(endsTakeEffect) and not(invariant))

  // The bus gives up, and its call does nothing.
  run bugTheBusGivesUpTest =
    startsWith(Set((3, 1)), Set())
      .then(ends(1))
      .then(tells(1))
      .then(enters(Callback))
      .then(isCalled(Subscribe, (3, 2)))
      .then(findsItHeldBugGivesUp(Bus))
      .expect(not(callsTakeEffect) and not(invariant))

  // The callback has seen the table before the bus adds a subscriber. It puts
  // back one without that subscriber.
  run bugASubscriptionIsLostTest =
    startsWith(Set((3, 1)), Set())
      .then(ends(1))
      .then(tells(1))
      .then(goes(Callback))
      .then(isCalled(Subscribe, (3, 2)))
      .then(3.reps(_ => goes(Bus)))
      .then(enters(Callback))
      .then(leavesBugSwapsBlindly(Callback))
      .expect(not(callsTakeEffect) and not(invariant))

  // The same with a retry that does not compute again.
  run bugARetryLosesASubscriptionTest =
    startsWith(Set((3, 1)), Set())
      .then(ends(1))
      .then(tells(1))
      .then(goes(Callback))
      .then(isCalled(Subscribe, (3, 2)))
      .then(3.reps(_ => goes(Bus)))
      .then(enters(Callback))
      .then(leavesBugKeepsItsNextState(Callback))
      .then(goes(Callback))
      .expect(not(callsTakeEffect) and not(invariant))

  // The callback reads the table while the registration is being logged, and
  // puts back one in which the new subscriber is not watched.
  run bugAWatchIsLostTest =
    startsWith(Set((3, 1)), Set())
      .then(isCalled(Subscribe, (3, 2)))
      .then(goes(Bus))
      .then(ends(1))
      .then(tells(1))
      .then(goes(Callback))
      .then(2.reps(_ => goes(Bus)))
      .then(enters(Callback))
      .then(leavesBugSwapsBlindly(Callback))
      .expect(not(membersAreWatched) and callsTakeEffect and not(invariant))

  // A call ends the watch, and the callback logs the end anyway.
  run bugALostRaceIsLoggedTest =
    startsWith(Set((3, 1)), Set())
      .then(ends(1))
      .then(tells(1))
      .then(goes(Callback))
      .then(isCalled(Unsubscribe, (3, 1)))
      .then(3.reps(_ => goes(Bus)))
      .then(enters(Callback))
      .then(leavesBugLogsALostRace(Callback))
      .expect(not(endsAreLoggedOnce) and not(invariant))

  // The callback takes the pair out, and the call says that it did.
  run bugALostRaceAnswersTrueTest =
    startsWith(Set((3, 1)), Set())
      .then(ends(1))
      .then(tells(1))
      .then(3.reps(_ => goes(Callback)))
      .then(isCalled(Unsubscribe, (3, 1)))
      .then(goes(Bus))
      .then(goes(Callback))
      .then(enters(Bus))
      .then(leavesBugAnswersForALostRace(Bus))
      .expect(not(answersAreTrue) and callsTakeEffect and not(invariant))

  // The end is logged while the registration still is.
  run bugTheEndIsLoggedFirstTest =
    startsWith(Set(), Set())
      .then(isCalled(Subscribe, (3, 1)))
      .then(enters(Bus))
      .then(leavesBugWatchesAtOnce)
      .then(ends(1))
      .then(tells(1))
      .then(2.reps(_ => goes(Callback)))
      .expect(not(registrationsAreLoggedFirst) and not(invariant))

  // A subscriber whose end was told before it subscribed stays for ever.
  run bugNobodyAsksTest =
    startsWith(Set(), Set(1))
      .then(isCalled(Subscribe, (3, 1)))
      .then(2.reps(_ => goes(Bus)))
      .then(enters(Bus))
      .then(leavesBugAsksWrongly(Set()))
      .expect(not(endsTakeEffect) and not(invariant))

  // A live subscriber leaves the table although `subscribe` answered `true`.
  run bugALiveSubscriberIsCalledEndedTest =
    startsWith(Set(), Set())
      .then(isCalled(Subscribe, (3, 1)))
      .then(2.reps(_ => goes(Bus)))
      .then(enters(Bus))
      .then(leavesBugAsksWrongly(Set(1)))
      .then(4.reps(_ => goes(Bus)))
      .expect(outcome.finished == Subscribe and not(callsTakeEffect) and not(invariant))

  // The bus adds a subscription after the callback has listed the others, finds
  // the old watch still there and does not ask. Then the watch ends.
  run bugThePairsGoFirstTest =
    startsWith(Set((2, 1)), Set())
      .then(ends(1))
      .then(tellsBugTakesThePairsFirst(1))
      .then(goes(Callback))
      .then(isCalled(Subscribe, (3, 1)))
      .then(2.reps(_ => goes(Bus)))
      .then(all { assert(outcome.finished == Subscribe), 3.reps(_ => goes(Callback)) })
      .then(goesOnBugEndsAWatch)
      .then(goes(Callback))
      .expect(not(membersAreWatched) and not(invariant))

  // The bus watches the subscriber for its new subscription, and the callback
  // ends that watch.
  run bugARemovalEndsANewWatchTest =
    startsWith(Set((2, 1)), Set())
      .then(ends(1))
      .then(tells(1))
      .then(3.reps(_ => goes(Callback)))
      .then(isCalled(Subscribe, (3, 1)))
      .then(4.reps(_ => goes(Bus)))
      .then(3.reps(_ => goes(Callback)))
      .then(all { assert(invariant), goesOnBugEndsAWatch })
      .then(goes(Callback))
      .then(2.reps(_ => goes(Bus)))
      .expect(outcome.finished == Subscribe and not(membersAreWatched) and not(invariant))

  // The bus adds a subscription after the callback has read the table. The
  // callback ends the watch on the new state and goes through its old list.
  run bugAnOldListMissesASubscriptionTest =
    startsWith(Set((2, 1)), Set())
      .then(ends(1))
      .then(tells(1))
      .then(goes(Callback))
      .then(isCalled(Subscribe, (3, 1)))
      .then(2.reps(_ => goes(Bus)))
      .then(3.reps(_ => goes(Callback)))
      .then(all { assert(outcome.reported == Set(1)), goesOnBugKeepsAnOldList(Set(2)) })
      .then(2.reps(_ => goes(Callback)))
      .expect(outcome.finished == Told and not(membersAreWatched) and not(invariant))

  // An event goes to a subscriber whose end was told before.
  run bugAnEventReachesTheEndedTest =
    startsWith(Set((3, 1), (3, 2)), Set())
      .then(ends(1))
      .then(tells(1))
      .then(5.reps(_ => goes(Callback)))
      .then(publishesBugWithoutLooking(3))
      .expect(not(eventsReachTheCurrentMembers) and not(invariant))

  // The bus remembers an address and does not hold the state that lay there.
  // A later state comes to lie at the same address, and the bus takes the old
  // one for current.
  run bugAnAddressIsUsedAgainTest =
    startsWith(Set((3, 1)), Set())
      .then(ends(1))
      .then(tells(1))
      .then(2.reps(_ => goes(Callback)))
      .then(all { assert(not(isFree(0))), runsOn(Callback, 0) })
      .then(goes(Callback))
      .then(all { assert(not(sameAddressSameState) and not(invariant)), isCalled(Publish, (3, 1)) })
      .expect(not(eventsReachTheCurrentMembers) and not(invariant))
}

// The proof by induction. A trace starts in `init`, or in any state at all. From
// the latter it takes one step if the invariant holds there. When no such trace
// breaks the invariant, no trace of `actor_event_bus_swap` does, however long.
module actor_event_bus_swap_induction {
  import actor_event_bus_swap as bus

  // The trace has started in any state, and has not taken its step.
  var isAnywhere: bool

  action init = any {
    all { isAnywhere' = false, bus::init },
    all { isAnywhere' = true, bus::initAnywhere },
  }

  action step = all { isAnywhere, bus::invariant, isAnywhere' = false, bus::step }

  // `isAnywhere or bus::invariant`. The checker takes the parts of a `forall` one
  // by one, which is quicker.
  val invariant = (if (isAnywhere) Set() else Set(true)).forall(_ => bus::invariant)
}
