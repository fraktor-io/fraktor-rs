// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// Whom the kernel tells of a child that starts at once (#102): the parent
// when it logs the child, and the dead letters when the parent has closed.
//
// Pekko v2.0.0 queues `Supervise` at the parent while it builds the child
// (`ActorRef.scala:343`, `dungeon/Dispatch.scala:110-113`), and starts the
// child afterwards (`dungeon/Dispatch.scala:130-134`). A child on the calling
// thread runs inside its start. It may stop its parent there, and it may stop
// there itself, so the order of the two decides what lies in the queue of the
// parent. A parent waits for its children before it closes
// (`dungeon/FaultHandling.scala:180-212`), so one that is open when the child
// is built always takes a `Supervise` that was queued before the start. All
// it does then is to log the child, unless it is stopping
// (`ActorCell.scala:712-733`).
//
// The kernel makes the child known to its parent itself, before either runs.
// It announces the child only to a parent that logs it or that has closed,
// before the child starts (`SharedTables::finish_installed_actor`). `pekko`
// follows the same history with every parent told. The invariant states that
// the two never differ, so leaving the announcement out is not seen.
module child_announcement {
  type Parent = Open | Stopping | Closed
  type Child = Unmade | Starting | Running | Ended
  type Notice = Terminate | Supervise | ChildEnded

  type Family = {
    // The parent logs its lifecycle (`pekko.actor.debug.lifecycle`).
    logs: bool,
    parent: Parent,
    // The parent handles a message, so its system messages wait.
    inTurn: bool,
    queue: List[Notice],
    child: Child,
    // The parent has the child among its children.
    kept: bool,
    // The lines `now supervising` of the parent.
    supervising: int,
    // `Supervise` among the dead letters.
    dead: int,
  }

  var family: Family
  var pekko: Family
  // The parent closed after the creation had passed its checks.
  var overtaken: bool

  pure def take(s: Family, notice: Notice): Family =
    if (s.parent == Closed) {
      if (notice == Supervise) { ...s, dead: s.dead + 1 } else s
    } else match notice {
      | Terminate =>
        if (not(s.kept)) { ...s, parent: Closed }
        else if (s.child == Running)
          { ...s, parent: Stopping, child: Ended, queue: s.queue.append(ChildEnded) }
        else { ...s, parent: Stopping }
      | Supervise =>
        if (s.logs and s.parent == Open) { ...s, supervising: s.supervising + 1 } else s
      | ChildEnded =>
        { ...s, kept: false, parent: if (s.parent == Stopping) Closed else s.parent }
    }

  pure def pass(s: Family): Family =
    s.queue.foldl({ ...s, queue: [] }, (taken, notice) => take(taken, notice))

  // The second pass takes the end of a child that the first one stopped.
  pure def settle(s: Family): Family = pass(pass(s))

  // A parent on the calling thread takes a system message at once unless it
  // handles a message.
  pure def send(s: Family, notice: Notice): Family = {
    val queued = { ...s, queue: s.queue.append(notice) }
    if (s.inTurn) queued else settle(queued)
  }

  pure def announce(s: Family, everyone: bool): Family =
    if (everyone or s.logs or s.parent == Closed) send(s, Supervise) else s

  // What the child is sent inside its start waits until the start is over.
  pure def start(s: Family, stopsParent: bool, stopsItself: bool): Family = {
    val begun = { ...s, child: Starting }
    val asked = if (stopsParent) send(begun, Terminate) else begun
    if (stopsItself or asked.parent == Stopping) send({ ...asked, child: Ended }, ChildEnded)
    else { ...asked, child: Running }
  }

  pure def create(s: Family, everyone: bool, stopsParent: bool, stopsItself: bool): Family = {
    val known = { ...s, kept: true }
    start(announce(known, everyone), stopsParent, stopsItself)
  }

  pure def turnOf(
    s: Family, everyone: bool, stopsFirst: bool, stopsParent: bool, stopsItself: bool
  ): Family = {
    val entered = { ...s, inTurn: true }
    val asked = if (stopsFirst) send(entered, Terminate) else entered
    settle({ ...create(asked, everyone, stopsParent, stopsItself), inTurn: false })
  }

  action initWith(logs: bool): bool = {
    val fresh = {
      logs: logs, parent: Open, inTurn: false, queue: [], child: Unmade, kept: false, supervising: 0, dead: 0,
    }
    all { family' = fresh, pekko' = fresh, overtaken' = false }
  }

  action init = { nondet logs = Bool.oneOf() initWith(logs) }

  // The parent makes the child in the turn of a message, in which it may have
  // stopped itself before.
  action turnWith(stopsFirst: bool, stopsParent: bool, stopsItself: bool): bool = all {
    family.parent == Open,
    family.child == Unmade,
    family' = turnOf(family, false, stopsFirst, stopsParent, stopsItself),
    pekko' = turnOf(pekko, true, stopsFirst, stopsParent, stopsItself),
    overtaken' = overtaken,
  }

  action turn = {
    nondet stopsFirst = Bool.oneOf()
    nondet stopsParent = Bool.oneOf()
    nondet stopsItself = Bool.oneOf()
    turnWith(stopsFirst, stopsParent, stopsItself)
  }

  // Somebody else makes the child of a parent that handles no message.
  action outsideWith(stopsParent: bool, stopsItself: bool): bool = all {
    family.parent == Open,
    family.child == Unmade,
    family' = create(family, false, stopsParent, stopsItself),
    pekko' = create(pekko, true, stopsParent, stopsItself),
    overtaken' = overtaken,
  }

  action outside = {
    nondet stopsParent = Bool.oneOf()
    nondet stopsItself = Bool.oneOf()
    outsideWith(stopsParent, stopsItself)
  }

  // The parent closes while somebody else makes the child: after the checks
  // of the creation, before the child is known to the parent.
  action overtakeWith(stopsParent: bool, stopsItself: bool): bool = all {
    family.parent == Open,
    family.child == Unmade,
    family' = create({ ...family, parent: Closed }, false, stopsParent, stopsItself),
    pekko' = create({ ...pekko, parent: Closed }, true, stopsParent, stopsItself),
    overtaken' = true,
  }

  action overtake = {
    nondet stopsParent = Bool.oneOf()
    nondet stopsItself = Bool.oneOf()
    overtakeWith(stopsParent, stopsItself)
  }

  // A parent that was told nothing stops its child as any other does.
  action stopParent = all {
    family.child != Unmade,
    family' = send(family, Terminate),
    pekko' = send(pekko, Terminate),
    overtaken' = overtaken,
  }

  action step = any { turn, outside, overtake, stopParent }

  val unseen = family == pekko

  val deadOnlyIfClosedBefore = (family.dead > 0) == overtaken

  val logsWhatItKeeps = and {
    family.supervising <= 1,
    (family.supervising == 1) implies family.logs,
    (family.logs and family.kept and family.parent == Open) implies family.supervising == 1,
  }

  val invariant = and { unseen, deadOnlyIfClosedBefore, logsWhatItKeeps }

  // The child ends inside the creation, before its parent takes its own stop.
  run stoppedParentTakesTheAnnouncementTest = initWith(true).then(turnWith(true, false, true))
    .expect(invariant and family.parent == Closed and family.supervising == 0 and family.dead == 0)

  // The parent closes while the child starts.
  run childThatClosesItsParentTest = initWith(false).then(outsideWith(true, false))
    .expect(invariant and family.parent == Closed and family.child == Ended and family.dead == 0)

  run loggingParentTest = initWith(true).then(outsideWith(false, false)).then(stopParent)
    .expect(invariant and family.supervising == 1 and family.parent == Closed and family.child == Ended)

  run overtakenCreationTest = initWith(false).then(overtakeWith(false, true))
    .expect(invariant and family.dead == 1 and family.supervising == 0)
}
