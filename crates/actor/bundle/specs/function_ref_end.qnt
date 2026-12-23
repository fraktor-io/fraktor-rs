// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// How a function reference ends that has something below it (#2370). A step is
// one section of the lock of the executor's tables. Other threads come in
// between any two of them.
//
// Pekko v2.0.0:
//
// - One section of `FunctionRef.stop` takes everybody who watches the
//   reference. So only one caller tells the end, and it tells each of them once
//   (`ActorRef.scala:899-927`, 958-964).
// - Whoever comes before that section is told with the others, and whoever comes
//   after it is told at once (966-999). Whoever goes before it is off the list
//   (1001-1026). An actor drops the notice of what it no longer watches
//   (`dungeon/DeathWatch.scala:100-116`).
// - An actor that stops marks its children and asks them to stop
//   (`dungeon/FaultHandling.scala:180-212`), and ends once the last of them has
//   gone (`dungeon/Children.scala:246-263`,
//   `dungeon/FaultHandling.scala:327-351`).
// - `terminate` stops the user guardian (`ActorSystem.scala:1120-1148`). The
//   system guardian follows by itself (`ActorRefProvider.scala:345-377`), and the
//   end of the root completes `whenTerminated` (455-492). Nobody has to call the
//   system again.
//
// A difference that is to go (#2508,
// `docs/pekko-differences/2508-function-ref-children.yaml`):
//
// - Pekko has nothing below a `FunctionRef`, a `MinimalActorRef`
//   (`ActorRef.scala:841-862`). Only an `ActorCell` takes children and function
//   references (`dungeon/Children.scala:59-95`). The kernel can put an actor
//   below a reference (`WeakActorSystem::spawn_child`), and a second reference
//   that it owns (`SharedTables::add_function_ref`). As long as it can, such a
//   reference waits for them, as an actor waits for its children.
// - An actor does all of this in its own turns, one after the other. A
//   function reference has no mailbox and so no turns. The thread that stops it
//   and the threads that end what is below it work at the same time, and meet
//   at the lock of the tables.
// - The list of the references that wait (`waiting_function_refs`) stands for
//   the `TerminatingChildrenContainer` of an actor. Whoever takes a reference
//   off the list tells its end, so nobody else does.
// - The end of the system waits for that list too. It looks at the list when it
//   is asked for, and again when a run returns. A thread that ends the reference
//   outside every run hands the pool a task that looks again.
//
// The model follows one reference. A reference that it owns is one of its
// parts. How that one ends is this model again, one level down.
module function_ref_end {
  // On the list of the live references, stopped and on the list of those that
  // wait, what is below it asked to stop, off the list.
  type Phase = Live | Closed | Asked | Ended

  // `close_function_ref`, the two sections of `stop_function_ref` after it, the
  // section that takes away what has ended (`child_ended_under` for an actor,
  // `finish_function_ref` for a reference), `tell_non_cell_watchers`,
  // `non_cell_add_watcher` and `non_cell_rem_watcher`. `EndSystem` is
  // `begin_termination` and what the pool does then. `GoOn` lets the end of the
  // system go on: the run returns, or `hand_end_to_pool` hands the pool a task.
  type Section = Close | Ask | Look | Leave | Tell | Watch | Unwatch | EndSystem | GoOn | Over

  var phase: Phase
  // What is below the reference and has not ended: the actor `a`, the
  // reference `inner`.
  var left: Set[str]
  // Whom the reference has on its list, and who waits for its notice.
  var watchedBy: Set[str]
  var watching: Set[str]
  // Whom the thread that took the reference off the list has to tell.
  var notices: Set[str]
  // The notices that each of them got.
  var told: str -> int
  // The next section of each thread. `stop` stops the reference, `a` and
  // `inner` end the part of that name. `visitor` stops the reference too, or
  // lets `late` watch it, or takes back the watch of `first`, or asks the system
  // to end.
  var places: str -> Section
  // The system has been asked to end, and has terminated.
  var ending: bool
  var down: bool

  action initWith(parts: Set[str], visit: Section): bool = all {
    phase' = Live,
    left' = parts,
    watchedBy' = Set("first"),
    watching' = Set("first"),
    notices' = Set(),
    told' = Set("first", "late").mapBy(_ => 0),
    places' = Set("stop", "visitor", "a", "inner").mapBy(thread =>
      if (thread == "stop") Close
      else if (thread == "visitor") visit
      else if (parts.contains(thread)) Leave else Over),
    ending' = false,
    down' = false,
  }

  action init = {
    nondet parts = Set(Set(), Set("a"), Set("inner"), Set("a", "inner")).oneOf()
    nondet visit = Set(Close, Watch, Unwatch, EndSystem).oneOf()
    initWith(parts, visit)
  }

  // The end of the system stops a reference that is live, as `stop` does. So the
  // model lets it come after the stop has begun.
  def canGoOn(thread: str): bool = match places.get(thread) {
    | Over => false
    | EndSystem => phase != Live
    | _ => true
  }

  action goOnWith(thread: str): bool = {
    val section = places.get(thread)
    val rest = if (section == Leave) left.exclude(Set(thread)) else left
    val looks = section == Look or section == Leave
    val ends = looks and phase == Asked and rest == Set()
    val now = match section {
      | Close => if (phase == Live) Closed else phase
      | Ask => Asked
      | _ => if (ends) Ended else phase
    }
    val isOpen = phase != Ended
    val listed = match section {
      | Watch => if (isOpen) watchedBy.union(Set("late")) else watchedBy
      | Unwatch => if (isOpen) watchedBy.exclude(Set("first")) else watchedBy
      | _ => watchedBy
    }
    val gets = match section {
      | Tell => notices.intersect(watching)
      | Watch => if (isOpen) Set() else Set("late")
      | _ => Set()
    }
    val goesDown = match section {
      // The run that ends `a` or `inner` holds the system back until it returns.
      | EndSystem => phase == Ended and Set("a", "inner").forall(part => places.get(part) == Over)
      | GoOn => true
      | _ => false
    }
    val upNext = match section {
      | Close => if (phase == Live) Ask else Over
      | Ask => Look
      | Tell => if (ending) GoOn else Over
      | _ => if (ends) Tell else Over
    }
    // Tells the replay whether the thread comes to its end here.
    nondet isLast = Set(upNext == Over).oneOf()
    all {
      canGoOn(thread),
      phase' = now,
      left' = rest,
      watchedBy' = if (ends) Set() else listed,
      watching' = match section {
        | Watch => watching.union(Set("late")).exclude(gets)
        | Unwatch => watching.exclude(Set("first"))
        | _ => watching.exclude(gets)
      },
      notices' = if (ends) watchedBy else notices,
      told' = told.keys().mapBy(who => told.get(who) + if (gets.contains(who)) 1 else 0),
      places' = places.set(thread, upNext),
      ending' = (ending or section == EndSystem),
      down' = (down or goesDown),
    }
  }

  action goOn = {
    nondet thread = places.keys().filter(name => canGoOn(name)).oneOf()
    goOnWith(thread)
  }

  val over = places.keys().forall(thread => places.get(thread) == Over)

  // The system terminates once the reference waits no more.
  action shutDown = all {
    over,
    phase' = phase,
    left' = left,
    watchedBy' = watchedBy,
    watching' = watching,
    notices' = notices,
    told' = told,
    places' = places,
    ending' = ending,
    down' = (phase == Ended),
  }

  action step = any { goOn, shutDown }

  // Nor does the system terminate before the reference has ended.
  val endsAfterItsParts = and {
    phase == Ended implies left == Set(),
    down implies phase == Ended,
  }

  val toldOnce = told.keys().forall(who => and {
    told.get(who) <= 1,
    told.get(who) == 1 implies phase == Ended,
  })

  // Nobody who waits is missing from the list, and nobody who has gone is on it.
  val listIsRight = phase != Ended implies watchedBy == watching

  val endsAtLast = over implies phase == Ended and watching == Set() and (ending implies down)

  val invariant = and { endsAfterItsParts, toldOnce, listIsRight, endsAtLast }

  // The last actor leaves right after the stop has asked it.
  run lastActorLeavesInsideTheStopTest = initWith(Set("a"), Close)
    .then(2.reps(_ => goOnWith("stop")))
    .expect(places.get("stop") == Look)
    .then(2.reps(_ => goOnWith("a")))
    .expect(told.get("first") == 1)
    .then(goOnWith("stop"))
    .then(goOnWith("visitor"))
    .expect(over and invariant)
    .then(shutDown)
    .expect(down)

  // The first part leaves inside the stop, and the second one after it.
  run secondPartLeavesAfterTheStopTest = initWith(Set("a", "inner"), Close)
    .then(goOnWith("stop"))
    .then(goOnWith("a"))
    .then(2.reps(_ => goOnWith("stop")))
    .expect(places.get("stop") == Over and phase == Asked)
    .then(2.reps(_ => goOnWith("inner")))
    .expect(told.get("first") == 1)

  // `late` comes when the reference is closed and nobody has been asked.
  run watcherComesInsideTheStopTest = initWith(Set("a"), Watch)
    .then(goOnWith("stop"))
    .then(goOnWith("visitor"))
    .expect(told.get("late") == 0)
    .then(2.reps(_ => goOnWith("stop")))
    .then(2.reps(_ => goOnWith("a")))
    .expect(told == Map("first" -> 1, "late" -> 1))

  // The system is asked to end while only the stop itself is left to wait for.
  run systemEndsAfterTheStopTest = initWith(Set(), EndSystem)
    .then(goOnWith("stop"))
    .then(goOnWith("visitor"))
    .expect(ending and not(down))
    .then(4.reps(_ => goOnWith("stop")))
    .expect(told.get("first") == 1 and down)
}
