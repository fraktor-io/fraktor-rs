// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// How a function reference of an actor ends (#2370, #2508, #2721). The thread that
// ends it goes through several sections of locks. Other threads come in between any
// two of them.
//
// Pekko v2.0.0:
//
// - Nothing is below a `FunctionRef`, a `MinimalActorRef` (`ActorRef.scala:858-862`),
//   so it waits for nobody. Only an `ActorCell` takes children and function
//   references (`dungeon/Children.scala:59-95`).
// - `stop` first swaps the function for one that sends to the dead letters
//   (`ActorRef.scala:958-964`).
// - One section takes everybody who watches the reference and all that it
//   watches (899-918). So only one caller tells the end, and it tells each of them
//   once. Outside that section the reference first sends an `Unwatch` to what it
//   watched, and then tells those who watched it (920-927).
// - Whoever comes before that section is told with the others, and whoever comes
//   after it is told at once (966-999). Whoever goes before it is off the list
//   (1001-1026).
// - `removeFunctionRef` ends one reference, from any thread
//   (`dungeon/Children.scala:97-113`). An actor that ends stops those it has left
//   (115-120), before it tells those who watch the actor itself
//   (`dungeon/FaultHandling.scala:259-265`).
//
// Deliberate differences:
//
// - In Pekko the owner has a map of its references, and each reference has a lock
//   for its sets. Whoever takes a reference off the map stops it. Here all actors
//   of a system share one table and one lock
//   (`docs/pekko-differences/2440-actor-table-per-system.yaml`), and the section
//   that takes the sets also takes the reference off the table. So a second thread
//   can still find a reference whose function is gone. It swaps nothing, and one
//   of the two gets the sets.
// - In Pekko an actor that takes a reference has its cell. Here it takes them from
//   the moment its parent has made it. A parent that stops before it supervises the
//   actor gives it up. The actor never starts, and its references end as those of
//   any other actor do.
//
// The model follows one reference, which watches one actor. It leaves out the
// callbacks that run when a reference has ended, and the functions directly below
// `/system`, which end in the same function. The replay's file has tests for both.
module function_ref_end {
  // The steps of `stop_function_ref`: the close of its boundary, the section that
  // takes it off the table, `release_non_cell_watches` and `tell_non_cell_watchers`.
  // Then a thread that ends the owner, in `finish_terminate` or, if it never starts,
  // in `abort_unstarted_child`, tells those who watch the owner. `Watch` and
  // `Unwatch` are `non_cell_add_watcher` and `non_cell_rem_watcher`. `EndSystem`
  // is `begin_termination` and what the pools do then: the owner ends, and after
  // it the system.
  type Section = Swap | Take | Release | Tell | Leave | Watch | Unwatch | EndSystem | Over

  // The owner has started.
  var started: bool
  // A message to the reference runs its function.
  var open: bool
  // The reference is in the table.
  var listed: bool
  // The actor that the reference watches has not been sent the `Unwatch`.
  var holds: bool
  // Whom the reference has on its list, and who waits for its notice.
  var watchedBy: Set[str]
  var waiting: Set[str]
  // Whom the thread that took the reference off the table has to tell. Someone of
  // them who takes the watch back now is still told.
  var notices: Set[str]
  // The notices that each of them got.
  var told: str -> int
  // `first` watches the owner too, and has been told its end.
  var ownerTold: bool
  // The system has terminated.
  var down: bool
  // The next section of each thread. `stop` removes the reference. `visitor` ends
  // the owner, or lets `late` watch the reference, or takes back the watch of
  // `first`, or ends the system.
  var places: str -> Section

  action initWith(visit: Section, starts: bool): bool = all {
    started' = starts,
    open' = true,
    listed' = true,
    holds' = true,
    watchedBy' = Set("first"),
    waiting' = Set("first"),
    notices' = Set(),
    told' = Set("first", "late").mapBy(_ => 0),
    ownerTold' = false,
    down' = false,
    places' = Map("stop" -> Swap, "visitor" -> visit),
  }

  action init = {
    nondet visit = Set(Swap, Watch, Unwatch, EndSystem).oneOf()
    nondet starts = Set(true, false).oneOf()
    initWith(visit, starts)
  }

  // What the thread does next. It has nothing to do in a section that another
  // thread has been in.
  def upNext(thread: str): Section = match places.get(thread) {
    | Swap => if (open) Swap else if (listed) Take else Leave
    | Take => if (listed) Take else Leave
    | _ => places.get(thread)
  }

  action goOnWith(thread: str): bool = {
    val now = upNext(thread)
    val endsAll = now == EndSystem and listed
    val takes = now == Take or endsAll
    val gets = match now {
      | Tell => notices
      | Watch => if (listed) Set() else Set("late")
      | _ => if (endsAll) watchedBy else Set()
    }
    val listedNow = match now {
      | Watch => if (listed) watchedBy.union(Set("late")) else watchedBy
      | Unwatch => watchedBy.exclude(Set("first"))
      | _ => watchedBy
    }
    val after = match now {
      | Swap => Take
      | Take => Release
      | Release => if (notices == Set()) Leave else Tell
      // The owner still has to tell its own end.
      | Tell => if (thread == "visitor") Leave else Over
      | _ => Over
    }
    // Tells the replay whether the thread comes to its end here.
    nondet isLast = Set(after == Over).oneOf()
    all {
      now != Over,
      started' = started,
      open' = (open and now != Swap and not(endsAll)),
      listed' = (listed and not(takes)),
      holds' = (holds and now != Release and not(endsAll)),
      watchedBy' = if (takes) Set() else listedNow,
      waiting' = match now {
        | Watch => waiting.union(Set("late")).exclude(gets)
        | Unwatch => waiting.exclude(Set("first"))
        | _ => waiting.exclude(gets)
      },
      notices' = if (now == Take) watchedBy else notices,
      told' = told.keys().mapBy(who => told.get(who) + if (gets.contains(who)) 1 else 0),
      ownerTold' = (ownerTold or now == EndSystem or (now == Leave and thread == "visitor")),
      down' = (down or now == EndSystem),
      places' = places.set(thread, after),
    }
  }

  action goOn = {
    nondet thread = places.keys().filter(name => places.get(name) != Over).oneOf()
    goOnWith(thread)
  }

  val over = places.keys().forall(thread => places.get(thread) == Over)

  // Whatever has been left ends with the system.
  action shutDown = all {
    over,
    started' = started,
    open' = open,
    listed' = listed,
    holds' = holds,
    watchedBy' = watchedBy,
    waiting' = waiting,
    notices' = notices,
    told' = told,
    ownerTold' = true,
    down' = true,
    places' = places,
  }

  action step = any { goOn, shutDown }

  // Whoever hears of the end can send the reference a message, which finds the
  // function gone.
  val closedFirst = told.keys().forall(who => told.get(who) > 0 implies not(open))

  // The reference lets go of what it watched before it tells those on its list.
  val letsGoFirst = told.get("first") > 0 implies not(holds)

  val toldOnce = told.keys().forall(who => told.get(who) <= 1)

  // Nobody who waits is missing from the list, and nobody who has gone is on it. A
  // reference that has ended has no list.
  val listIsRight = watchedBy == if (listed) waiting else Set()

  // An owner ends after its references. Only a thread that has taken one off the
  // table can still be about to tell its end.
  val ownerLast = ownerTold implies and {
    not(listed),
    waiting == Set() or Set(Release, Tell).contains(places.get("stop")),
  }

  val endsAtLast = over implies not(listed or holds) and waiting == Set()

  val invariant = and { closedFirst, letsGoFirst, toldOnce, listIsRight, ownerLast, endsAtLast }

  // The owner ends the reference that another thread has begun to remove.
  run ownerEndsInsideTheRemovalTest = initWith(Swap, true)
    .then(goOnWith("stop"))
    .then(3.reps(_ => goOnWith("visitor")))
    .expect(told.get("first") == 1 and not(ownerTold))
    .then(goOnWith("stop"))
    .expect(places.get("stop") == Over)
    .then(goOnWith("visitor"))
    .expect(ownerTold and over and invariant)

  // The removal has taken the reference, and the owner does not wait for it.
  run ownerDoesNotWaitForTheRemovalTest = initWith(Swap, true)
    .then(2.reps(_ => goOnWith("stop")))
    .then(goOnWith("visitor"))
    .expect(ownerTold and told.get("first") == 0)
    .then(2.reps(_ => goOnWith("stop")))
    .expect(told.get("first") == 1 and over and invariant)

  // The parent gives up an owner that has a reference already.
  run ownerThatNeverStartsEndsItsReferenceTest = initWith(Swap, false)
    .then(4.reps(_ => goOnWith("visitor")))
    .expect(not(listed or holds or ownerTold) and told.get("first") == 1)
    .then(goOnWith("visitor"))
    .expect(ownerTold)
    .then(goOnWith("stop"))
    .expect(over and invariant)

  // `late` comes when the function is gone and the list is not.
  run watcherComesInsideTheStopTest = initWith(Watch, true)
    .then(goOnWith("stop"))
    .then(goOnWith("visitor"))
    .expect(told.get("late") == 0)
    .then(3.reps(_ => goOnWith("stop")))
    .expect(told == Map("first" -> 1, "late" -> 1))

  // `late` comes when the list has been taken, and hears of the end before `first`.
  run watcherComesAfterTheListIsTakenTest = initWith(Watch, true)
    .then(2.reps(_ => goOnWith("stop")))
    .then(goOnWith("visitor"))
    .expect(told == Map("first" -> 0, "late" -> 1))
    .then(2.reps(_ => goOnWith("stop")))
    .expect(told == Map("first" -> 1, "late" -> 1))

  // The system ends while a thread still has to tell `first`, and does not wait.
  run systemEndsInsideTheStopTest = initWith(EndSystem, true)
    .then(2.reps(_ => goOnWith("stop")))
    .then(goOnWith("visitor"))
    .expect(down and told.get("first") == 0)
    .then(2.reps(_ => goOnWith("stop")))
    .expect(told.get("first") == 1 and over and invariant)
}
