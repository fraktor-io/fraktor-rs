// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// How a function reference ends that has something below it (#2370). A step is
// one section of the lock of the executor's tables. Other threads come in
// between any two of them.
//
// Pekko v2.0.0:
//
// - Only one caller tells the end of a `FunctionRef`, the one that takes
//   `_watchedBy` (`ActorRef.scala:899-927`, called by `stop` at 958-964).
// - An actor that stops marks its children and asks them to stop
//   (`dungeon/FaultHandling.scala:180-212`), and ends once the last of them has
//   gone (`dungeon/Children.scala:246-262`,
//   `dungeon/FaultHandling.scala:328-352`).
//
// Changed on purpose:
//
// - Pekko has nothing below a `FunctionRef` (`ActorRef.scala:841-862`), so its
//   `stop` tells the end at once. The kernel can put an actor below one
//   (`WeakActorSystem::spawn_child`), and a second reference that it owns
//   (`SharedTables::add_function_ref`). Such a reference waits for them, as an
//   actor waits for its children. The wait has no original in Pekko.
// - An actor does all of this in its own turns, one after the other. A
//   function reference has no mailbox and so no turns. The thread that stops it
//   and the threads that end what is below it work at the same time, and meet
//   at the lock of the tables.
// - The list of the references that wait (`waiting_function_refs`) stands for
//   the `TerminatingChildrenContainer` of an actor. Whoever takes a reference
//   off the list tells its end, so nobody else does.
//
// The model follows one reference. A reference that it owns is one of its
// parts. How that one ends is this model again, one level down.
module function_ref_end {
  // Taken out of the live references, put on the list, children asked, taken
  // off the list.
  type Phase = Live | Closed | Recorded | Asked | Ended

  // `close_function_ref`, `stop_function_ref`, `stop_children_and_wait`,
  // `take_ended_function_ref`, the section that takes away what has ended
  // (`child_ended_under` for an actor, `finish_function_ref` for a reference),
  // and `notify_non_cell_watchers`.
  type Section = Close | Record | Ask | Look | Leave | Tell | Over

  var phase: Phase
  // What is below the reference and has not ended: the actor `a`, the
  // reference `inner`.
  var left: Set[str]
  // An actor has been below it, so there is a table of children to mark.
  var parent: bool
  // The notices of its end that a watcher got.
  var told: int
  // The next section of each thread. `stop` and `again` stop the reference, `a`
  // and `inner` end the part of that name.
  var places: str -> Section
  // The system has terminated.
  var down: bool

  action initWith(parts: Set[str]): bool = all {
    phase' = Live,
    left' = parts,
    parent' = parts.contains("a"),
    told' = 0,
    places' = Set("stop", "again", "a", "inner").mapBy(thread =>
      if (thread == "stop" or thread == "again") Close else if (parts.contains(thread)) Leave else Over),
    down' = false,
  }

  action init = {
    nondet parts = Set(Set(), Set("a"), Set("inner"), Set("a", "inner")).oneOf()
    initWith(parts)
  }

  action goOnWith(thread: str): bool = {
    val section = places.get(thread)
    val rest = if (section == Leave) left.exclude(Set(thread)) else left
    val looks = section == Look or section == Leave
    val ends = looks and phase == Asked and rest == Set()
    val now = match section {
      | Close => if (phase == Live) Closed else phase
      | Record => if (parent) Recorded else Asked
      | Ask => Asked
      | _ => if (ends) Ended else phase
    }
    // Tells the replay whether the section changes anything that others can see.
    nondet seen = Set(now != phase or section == Leave or section == Tell).oneOf()
    all {
      section != Over,
      phase' = now,
      left' = rest,
      parent' = parent,
      told' = if (section == Tell) told + 1 else told,
      places' = places.set(thread, match section {
        | Close => if (phase == Live) Record else Over
        // `stop_children_and_wait` changes nothing where no actor has been.
        | Record => if (parent) Ask else Look
        | Ask => Look
        | Tell => Over
        | _ => if (ends) Tell else Over
      }),
      down' = down,
    }
  }

  action goOn = {
    nondet thread = places.keys().filter(name => places.get(name) != Over).oneOf()
    goOnWith(thread)
  }

  val over = places.keys().forall(thread => places.get(thread) == Over)

  // The system terminates once the reference waits no more.
  action shutDown = all {
    over,
    phase' = phase,
    left' = left,
    parent' = parent,
    told' = told,
    places' = places,
    down' = (phase == Ended),
  }

  action step = any { goOn, shutDown }

  val endsAfterItsParts = phase == Ended implies left == Set()

  val toldOnce = and {
    told <= 1,
    told == 1 implies phase == Ended,
  }

  val endsAtLast = over implies told == 1

  val invariant = and { endsAfterItsParts, toldOnce, endsAtLast }

  // The last actor leaves right after the stop has asked it.
  run lastActorLeavesInsideTheStopTest = initWith(Set("a"))
    .then(3.reps(_ => goOnWith("stop")))
    .expect(places.get("stop") == Look)
    .then(2.reps(_ => goOnWith("a")))
    .expect(told == 1)
    .then(goOnWith("stop"))
    .then(goOnWith("again"))
    .expect(over and invariant)
    .then(shutDown)
    .expect(down)

  // The first part leaves inside the stop, and the second one after it.
  run secondPartLeavesAfterTheStopTest = initWith(Set("a", "inner"))
    .then(2.reps(_ => goOnWith("stop")))
    .then(goOnWith("a"))
    .then(2.reps(_ => goOnWith("stop")))
    .expect(places.get("stop") == Over and phase == Asked)
    .then(2.reps(_ => goOnWith("inner")))
    .expect(told == 1)
}
