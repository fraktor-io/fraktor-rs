// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// How a function reference of an actor ends (#2370, #2508). The thread that ends it goes
// through several sections of locks. Other threads come in between any two of them.
//
// - Nothing is below a `FunctionRef`, a `MinimalActorRef`, so it waits for nobody.
// - One section takes everybody who watches the reference and all that it watches. So only
//   one caller tells the end, and it tells each of them once.
// - Whoever comes before that section is told with the others, and whoever comes after it is
//   told at once. Whoever goes before it is off the list.
// - `removeFunctionRef` ends one reference, from any thread. An actor that ends stops those
//   it has left, before it tells those who watch the actor itself.
//
// Only an actor that has its cell has a reference (`function_ref_cell_contract.qnt`, #2773).
//
// The model follows one reference, which watches one actor. It leaves out the callbacks that
// run when a reference has ended, and the functions directly below `/system`, which end in
// the same function. The replay's file has tests for both.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:858-862, actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:899-1026, actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:97-120, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:259-265
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/FunctionRefSpec.scala:63-69, actor-tests/src/test/scala/org/apache/pekko/actor/FunctionRefSpec.scala:86-90
// Differences: in Pekko whoever takes a reference off the map of its owner stops it. Here all actors
// of a system share one table (`docs/pekko-differences/2440-actor-table-per-system.yaml`), and
// the section that takes the sets also ends the reference. So a second thread can still find a
// reference whose function is gone. It swaps nothing, and one of the two gets the sets.
module function_ref_end_impl {
  import function_ref_end_rules as contract from "../boundary/function_ref_end_boundary"

  // The sections of `stop_function_ref`: the close of its boundary, the section that ends it,
  // `release_function_ref_watches` and `tell_non_cell_watchers`. Then a thread that ends the
  // owner tells those who watch the owner (`Leave`). `EndSystem` is `begin_termination` and
  // what the pools do then: the owner ends, and after it the system.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:899-964
  type Section = Swap | Take | Release | Tell | Leave | Watch | Unwatch | EndSystem | Over

  // `watchedBy` is the list of the reference, and `waiting` who waits for its notice. `notices`
  // are those whom the thread that ended the reference has to tell. Someone of them who takes the
  // watch back now is still told. `places` has the next section of each thread: `stop` removes
  // the reference, and `visitor` ends the owner, or lets `late` watch the reference, or takes back
  // the watch of `first`, or ends the system.
  // fraktor-added: one record for the lists, the threads and the contract state.
  type State = {
    open: bool,
    listed: bool,
    holds: bool,
    watchedBy: Set[str],
    waiting: Set[str],
    notices: Set[str],
    places: str -> Section,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a live reference that `first` watches, and a visitor who comes to `visit` it.
  pure def startWith(visit: Section): State = {
    open: true,
    listed: true,
    holds: true,
    watchedBy: Set("first"),
    waiting: Set("first"),
    notices: Set(),
    places: Map("stop" -> Swap, "visitor" -> visit),
    seen: contract::initial,
  }

  // What the thread does next. It has nothing to do in a section that another thread has been in.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:904-918
  pure def upNext(s: State, thread: str): Section = match s.places.get(thread) {
    | Swap => if (s.open) Swap else if (s.listed) Take else Leave
    | Take => if (s.listed) Take else Leave
    | _ => s.places.get(thread)
  }

  // Where a thread goes after the section `now`. The owner still has to tell its own end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:259-265
  pure def follows(s: State, thread: str, now: Section): Section = match now {
    | Swap => Take
    | Take => Release
    | Release => if (s.notices == Set()) Leave else Tell
    | Tell => if (thread == "visitor") Leave else Over
    | _ => Over
  }

  // The list after the section `now`, if nobody takes it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:966-1026
  pure def listAfter(s: State, now: Section): Set[str] = match now {
    | Watch => if (s.listed) s.watchedBy.union(Set("late")) else s.watchedBy
    | Unwatch => s.watchedBy.exclude(Set("first"))
    | _ => s.watchedBy
  }

  // Whom the section `now` tells the end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:920-927
  pure def toldIn(s: State, now: Section, endsAll: bool): Set[str] = match now {
    | Tell => s.notices
    | Watch => if (s.listed) Set() else Set("late")
    | _ => if (endsAll) s.watchedBy else Set()
  }

  // fraktor-added: what the section `now` of `thread` shows outside.
  pure def seenAfter(s: State, thread: str, now: Section, gets: Set[str]): contract::Contract = match now {
    | Swap => contract::closes(s.seen)
    | Take => contract::ends(s.seen)
    | Release => contract::letsGo(s.seen)
    | Tell => contract::tells(s.seen, gets)
    | Watch => contract::answers(s.seen, gets)
    | Leave => if (thread == "visitor") contract::ownerEnds(s.seen) else s.seen
    | EndSystem => {
        val gone = contract::ends(contract::closes(s.seen))
        // A thread that has begun to stop the reference tells its watchers itself.
        val told = if (s.listed) contract::tells(contract::letsGo(gone), gets) else gone
        contract::systemEnds(contract::ownerEnds(told))
      }
    | _ => s.seen
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:899-964
  pure def goneOn(s: State, thread: str): State = {
    val now = upNext(s, thread)
    val endsAll = now == EndSystem and s.listed
    val takes = now == Take or endsAll
    val gets = toldIn(s, now, endsAll)
    {
      open: s.open and now != Swap and not(endsAll),
      listed: s.listed and not(takes),
      holds: s.holds and now != Release and not(endsAll),
      watchedBy: if (takes) Set() else listAfter(s, now),
      waiting: match now {
        | Watch => s.waiting.union(Set("late")).exclude(gets)
        | Unwatch => s.waiting.exclude(Set("first"))
        | _ => s.waiting.exclude(gets)
      },
      notices: if (now == Take) s.watchedBy else s.notices,
      places: s.places.set(thread, follows(s, thread, now)),
      seen: seenAfter(s, thread, now, gets),
    }
  }

  // fraktor-added: every thread has come to its end.
  pure def isOver(s: State): bool = s.places.keys().forall(thread => s.places.get(thread) == Over)

  // fraktor-added: the start of a named run.
  action initWith(visit: Section): bool = state' = startWith(visit)

  // fraktor-added: any visitor.
  action init: bool = {
    nondet visit = Set(Swap, Watch, Unwatch, EndSystem).oneOf()
    initWith(visit)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:899-964
  action goOnWith(thread: str): bool = {
    // Tells the replay whether the thread comes to its end here.
    nondet isLast = Set(follows(state, thread, upNext(state, thread)) == Over).oneOf()
    all { upNext(state, thread) != Over, state' = goneOn(state, thread) }
  }

  // fraktor-added: one of the threads goes on.
  action goOn: bool = {
    nondet thread = state.places.keys().filter(name => state.places.get(name) != Over).oneOf()
    goOnWith(thread)
  }

  // Whatever has been left ends with the system.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:259-265
  action shutDown: bool = all {
    isOver(state),
    state' = { ...state, seen: contract::systemEnds(contract::ownerEnds(state.seen)) },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { goOn, shutDown }

  // fraktor-added: the model shows outside what it does.
  val showsWhatItDoes: bool = and {
    state.seen.open == state.open,
    state.seen.live == state.listed,
    state.seen.holds == state.holds,
  }

  // Nobody who waits is missing from the list, and nobody who has gone is on it. A reference
  // that has ended has no list.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:966-1026
  val listIsRight: bool = state.watchedBy == if (state.listed) state.waiting else Set()

  // Only a thread that has ended the reference can still be about to tell its end when the
  // owner has told its own.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:115-120
  val ownerLast: bool = state.seen.ownerTold implies
    (state.waiting == Set() or Set(Release, Tell).contains(state.places.get("stop")))

  // fraktor-added: nothing is left of the reference when the threads have gone.
  val endsAtLast: bool = isOver(state) implies not(state.listed or state.holds) and state.waiting == Set()

  // fraktor-added: every rule of the model.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    showsWhatItDoes,
    listIsRight,
    ownerLast,
    endsAtLast,
  }

  // The owner ends the reference that another thread has begun to remove.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:97-120
  run ownerEndsInsideTheRemovalTest = initWith(Swap)
    .then(goOnWith("stop"))
    .then(3.reps(_ => goOnWith("visitor")))
    .expect(state.seen.told.get("first") == 1 and not(state.seen.ownerTold))
    .then(goOnWith("stop"))
    .expect(state.places.get("stop") == Over)
    .then(goOnWith("visitor"))
    .expect(state.seen.ownerTold and isOver(state) and invariant)

  // The removal has ended the reference, and the owner does not wait for it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala:97-120
  run ownerDoesNotWaitForTheRemovalTest = initWith(Swap)
    .then(2.reps(_ => goOnWith("stop")))
    .then(goOnWith("visitor"))
    .expect(state.seen.ownerTold and state.seen.told.get("first") == 0)
    .then(2.reps(_ => goOnWith("stop")))
    .expect(state.seen.told.get("first") == 1 and isOver(state) and invariant)

  // `late` comes when the function is gone and the list is not.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:966-993
  run watcherComesInsideTheStopTest = initWith(Watch)
    .then(goOnWith("stop"))
    .then(goOnWith("visitor"))
    .expect(state.seen.told.get("late") == 0)
    .then(3.reps(_ => goOnWith("stop")))
    .expect(state.seen.told == Map("first" -> 1, "late" -> 1) and invariant)

  // `late` comes when the list has been taken, and hears of the end before `first`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:994-998
  run watcherComesAfterTheListIsTakenTest = initWith(Watch)
    .then(2.reps(_ => goOnWith("stop")))
    .then(goOnWith("visitor"))
    .expect(state.seen.told == Map("first" -> 0, "late" -> 1))
    .then(2.reps(_ => goOnWith("stop")))
    .expect(state.seen.told == Map("first" -> 1, "late" -> 1) and invariant)

  // The system ends while a thread still has to let go and to tell `first`. It does not wait.
  // fraktor-added: only fraktor has one table for the reference and its system.
  run systemEndsInsideTheStopTest = initWith(EndSystem)
    .then(2.reps(_ => goOnWith("stop")))
    .then(goOnWith("visitor"))
    .expect(state.seen.down and state.seen.told.get("first") == 0)
    .then(2.reps(_ => goOnWith("stop")))
    .expect(state.seen.told.get("first") == 1 and isOver(state) and invariant)
}
