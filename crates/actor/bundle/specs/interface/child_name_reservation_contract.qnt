// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// The names of one parent's children, as its context reports them.
//
// Pekko v2.0.0:
// - Children.scala:313-351 reserves the name before the child starts and
//   ChildrenContainer.scala:142-145,205-210 refuse a name that is held with
//   "actor name [..] is not unique!".
// - Children.scala:132-142 marks a stopped child to die but keeps it in the
//   container; ChildrenContainer.scala:181-190 drops it, and frees its name,
//   only when the parent handles its termination
//   (Children.scala:246-262).
// - Children.scala:46,52 answer `children` and `child(name)` from the same
//   container, a TreeMap by name (ChildrenContainer.scala:120), so children
//   come by name, and a child that is stopping is still found by name.
// - A path lookup and an ActorSelection walk from the root through the
//   children by name (ActorRefProvider.scala:636-663, ActorRef.scala:400-420,
//   ActorSelection.scala:208-302), so they find what `child(name)` finds.
//
// Names 0 and 1 stand for "a" and "b". An incarnation is the number of the
// accepted creation that made it. `holder` is what `child(name)`, the path
// lookup and a selection from the root answer for each name, and `children`
// the names `children` lists.
// `stop` asks a child to stop and leaves its termination in flight; `settle`
// lets every child in flight terminate and the parent handle each
// termination.
module child_name_reservation {
  pure val NAMES = Set(0, 1)
  pure val NONE = -1
  // The replies of a step that is not a creation, and of a refused creation.
  // An accepted creation replies with the incarnation it made.
  pure val NO_REPLY = -2
  pure val REJECTED = -1

  var holder: int -> int
  var stopping: int -> bool
  var made: int
  var reply: int
  var children: List[int]
  // The incarnation each name must hold until its termination is handled,
  // kept apart from `holder` so that a step that frees or takes a name early
  // shows.
  var owed: int -> int

  pure def listed(h: int -> int): List[int] =
    if (h.get(0) == NONE) { if (h.get(1) == NONE) [] else [1] }
    else if (h.get(1) == NONE) [0]
    else [0, 1]

  action settleTo(h: int -> int, s: int -> bool, n: int, r: int, o: int -> int): bool = all {
    holder' = h,
    stopping' = s,
    made' = n,
    reply' = r,
    children' = listed(h),
    owed' = o,
  }

  action init = settleTo(Map(0 -> NONE, 1 -> NONE), Map(0 -> false, 1 -> false), 0, NO_REPLY, Map(0 -> NONE, 1 -> NONE))

  action spawn(n: int): bool =
    if (holder.get(n) == NONE)
      settleTo(holder.set(n, made), stopping, made + 1, made, owed.set(n, made))
    else
      settleTo(holder, stopping, made, REJECTED, owed)

  action stop(n: int): bool = all {
    holder.get(n) != NONE,
    settleTo(holder, stopping.set(n, true), made, NO_REPLY, owed),
  }

  pure def terminated(h: int -> int, s: int -> bool, n: int): int = if (s.get(n)) NONE else h.get(n)

  action settle = settleTo(
    Map(0 -> terminated(holder, stopping, 0), 1 -> terminated(holder, stopping, 1)),
    Map(0 -> false, 1 -> false),
    made,
    NO_REPLY,
    Map(0 -> terminated(owed, stopping, 0), 1 -> terminated(owed, stopping, 1)),
  )

  action step = any {
    nondet n = NAMES.oneOf()
    any { spawn(n), stop(n) },
    settle,
  }

  // A name is held exactly while its incarnation is owed: from the accepted
  // creation until the parent handles that child's termination.
  val heldWhileOwed = holder == owed
  // No two names hold the same incarnation.
  val incarnationsAreUnique = holder.get(0) == NONE or holder.get(0) != holder.get(1)
  // An accepted creation holds the incarnation it just made.
  val acceptedIsHeld = reply < 0 or (reply == made - 1 and (holder.get(0) == reply or holder.get(1) == reply))
  // `children` lists exactly the held names, by name: a stopping child stays
  // listed until its termination is handled.
  pure def heldByName(h: int -> int): List[int] = [0, 1].foldl([], (names, n) => if (h.get(n) == NONE) names else names.append(n))
  val childrenByName = children == heldByName(holder) and (children.length() < 2 or children[0] < children[1])

  val invariant = heldWhileOwed and incarnationsAreUnique and acceptedIsHeld and childrenByName

  run reservedNameTest =
    init
      .then(spawn(0))
      .expect(reply == 0 and children == [0])
      .then(spawn(0))
      .expect(reply == REJECTED and holder.get(0) == 0)
      .then(spawn(1))
      .expect(reply == 1 and children == [0, 1])
      .then(stop(0))
      .expect(holder.get(0) == 0 and children == [0, 1])
      .then(spawn(0))
      .expect(reply == REJECTED and holder.get(0) == 0)
      .then(settle)
      .expect(holder.get(0) == NONE and children == [1])
      .then(spawn(0))
      .expect(reply == 2 and holder.get(0) == 2)

  run childrenByNameTest =
    init
      .then(spawn(1))
      .then(spawn(0))
      .expect(children == [0, 1] and holder == Map(0 -> 1, 1 -> 0))
      .then(stop(1))
      .then(stop(1))
      .expect(children == [0, 1])
      .then(settle)
      .expect(children == [0] and holder == Map(0 -> 1, 1 -> NONE))

  run stoppingSoleChildTest =
    init
      .then(spawn(0))
      .then(stop(0))
      .expect(children == [0] and holder.get(0) == 0)
      .then(spawn(0))
      .expect(reply == REJECTED and children == [0])
      .then(settle)
      .expect(children == [] and holder.get(0) == NONE)
      .then(spawn(0))
      .expect(reply == 1 and children == [0])

  run reuseBothNamesTest =
    init
      .then(spawn(0))
      .then(spawn(1))
      .then(stop(0))
      .then(stop(1))
      .then(settle)
      .expect(children == [] and holder == Map(0 -> NONE, 1 -> NONE))
      .then(spawn(1))
      .then(spawn(0))
      .expect(holder == Map(0 -> 3, 1 -> 2) and children == [0, 1])
}
