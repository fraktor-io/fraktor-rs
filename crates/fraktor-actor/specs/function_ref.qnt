// spec-kind: interface
// function_ref (crates/fraktor-actor-kernel/src/kernel/actor, the FunctionRef
// of #192: ActorContext::add_function_ref / remove_function_ref and the
// executor's function ref registry).
//
// Actors are 1 (SupSuper) and 2 (Super, a child of 1); function refs
// carry consecutive ids from 0 and are never reused. `registered` is
// the live registry, `parentOf` maps a ref to the actor that created
// it, and `ownedKeys` records the keys still held by their owners.
// Pekko removes a key in `removeFunctionRef` and takes the whole table
// in `stopFunctionRefs` (`dungeon/Children.scala:96-119`).
// `deliveryWatchers` is the ordinary DeathWatch table (a pair
// (watcher, target); notifying removes the pair), and `watching` is
// the function refs' own table, which survives a notice until the ref
// unwatches or stops (design F3). `terminatedList` records every
// Terminated delivery in order, so "exactly once" can be stated even
// though a set would hide a duplicate. `mustStayWatching` is a ghost
// set: when a target ends, its function ref watchers are recorded
// there, and unwatch or the watcher's own stop removes the pair
// again; the invariant says those pairs are still in `watching`.
// Watching a ref that already ended answers with a notice on every
// call, as the code does, so "exactly once" is stated over the
// notices one end causes (`endNotices`), not over those answers.
// `runLog` and `endLog` record handler runs and ref ends with a
// logical clock, so `noForwardAfterRemoval` can compare the two.
// A send comes from a sender or from noSender. `noneSeen` counts the
// runs whose function received no sender, and `deadFromDeadLetters` the
// dead letters, of sends to an ended ref, whose sender is the system's
// dead letters; the ghosts `noSenderRuns` and `noSenderDead` count the
// sends from noSender that must give each (#1720).
// Refs end one at a time in registration order (increasing id), as
// the executor ends them: a watcher is told about a ref's end only
// if the watcher itself has not ended earlier in the same sequence
// (`noticesForSeq`).
//
// The stepped stop (#637) splits a parent's stop the way the executor
// runs it: `beginStop` takes the parent's references in one snapshot
// (`pending`, as Pekko's `stopFunctionRefs` takes the map at once,
// `dungeon/Children.scala:115-119`), `stopNextRef` ends them one at a
// time in registration order, and between two of them a termination
// callback may stop another reference (`removeRef`) or fail
// (`callbackFails`); nothing else happens while the stop runs. A reference ends
// only if it is still registered, as `sendTerminated` empties
// `_watchedBy` once (`ActorRef.scala:899-927`). A failure does not cut
// the stop short: `finishStop` still ends the parent, as the `try`/`finally`
// chain of `finishTerminate` does (`dungeon/FaultHandling.scala:247-276`).
//
// #578: a failure never leaves to the caller that drove the stop. Pekko runs
// a termination callback in `Future.andThen` on the system dispatcher, which
// hands what it throws to `reportFailure` (`ActorSystem.scala:1335-1363`), and
// that publishes an `Error` (`AbstractDispatcher.scala:220-224`). So
// `callbackFails` reports the failure at once (`reported`), and `escaped`
// stays false; the defect of #578 raised the kept failure again once the
// stop had ended (`escapeBugRethrow`). The Rust tests for these runs are the
// `issue637_` and `issue578_` tests in `tests/system_termination_test.rs`;
// `function_ref_mbt_test.rs` replays the traces, the stepped stop included.
module function_ref {
  type Action = Init | AddRef({ parent: int }) | RemoveRef({ r: int })
    | RecreateParentAtSamePath | RejectWrongParent({ r: int })
    | StopActor({ a: int }) | WatchByActor({ r: int }) | WatchByRef({ w: int, r: int })
    | WatchByRefDelivery({ w: int, r: int }) | UnwatchByRef({ w: int, r: int })
    | SendTo({ r: int, fromNoSender: bool }) | BeginStop({ a: int }) | StopNextRef | CallbackFails | FinishStop | Escape

  // Both simulation and named runs replay this action and its arguments.
  var lastAction: Action
  var registered: Set[int]
  var parentOf: Set[(int, int)]
  var ownedKeys: Set[(int, int)]
  var aliveActors: Set[int]
  var actorParent: Set[(int, int)]
  var deliveryWatchers: Set[(int, int)]
  var watching: Set[(int, int)]
  var terminatedList: List[(int, int)]
  var endNotices: List[(int, int)]
  var mustStayWatching: Set[(int, int)]
  var nextRef: int
  var forwarded: int
  var deadMessages: int
  var runLog: List[(int, int)]
  var endLog: List[(int, int)]
  var clock: int
  var pending: List[int]
  var stopper: int
  var failed: bool
  // The failure of the current stop has been published as an `Error` (#578).
  var reported: bool
  // A failure reached the caller that drove the stop; only a defect sets it.
  var escaped: bool
  // The sends whose function received no sender (`None`), and the dead
  // letters of sends to an ended reference whose sender is the system's
  // dead letters. The ghosts count the sends from noSender that must give
  // each of them.
  var noneSeen: int
  var deadFromDeadLetters: int
  var noSenderRuns: int
  var noSenderDead: int

  pure val Probe = 999

  pure def parentOfRef(parents: Set[(int, int)], r: int): int =
    parents.filter(p => p._1 == r).fold(-1, (acc, p) => p._2)

  action init = all {
    lastAction' = Init,
    registered' = Set(),
    parentOf' = Set(),
    ownedKeys' = Set(),
    aliveActors' = Set(1, 2),
    actorParent' = Set((2, 1)),
    deliveryWatchers' = Set(),
    watching' = Set(),
    terminatedList' = [],
    endNotices' = [],
    mustStayWatching' = Set(),
    nextRef' = 0,
    forwarded' = 0,
    deadMessages' = 0,
    runLog' = [],
    endLog' = [],
    clock' = 0,
    pending' = [],
    stopper' = -1,
    failed' = false,
    reported' = false,
    escaped' = false,
    noneSeen' = 0,
    deadFromDeadLetters' = 0,
    noSenderRuns' = 0,
    noSenderDead' = 0,
  }

  // The senders the functions and dead letters received, left as they are.
  action keepSenderVars = all {
    noneSeen' = noneSeen,
    deadFromDeadLetters' = deadFromDeadLetters,
    noSenderRuns' = noSenderRuns,
    noSenderDead' = noSenderDead,
  }

  // The variables of the stepped stop, left as they are.
  action keepStopVars = all {
    pending' = pending,
    stopper' = stopper,
    failed' = failed,
    reported' = reported,
    escaped' = escaped,
  }

  // Every variable of the references and actors, left as they are.
  action keepRefVars = all {
    keepSenderVars,
    registered' = registered,
    parentOf' = parentOf,
    ownedKeys' = ownedKeys,
    aliveActors' = aliveActors,
    actorParent' = actorParent,
    deliveryWatchers' = deliveryWatchers,
    watching' = watching,
    terminatedList' = terminatedList,
    endNotices' = endNotices,
    mustStayWatching' = mustStayWatching,
    nextRef' = nextRef,
    forwarded' = forwarded,
    deadMessages' = deadMessages,
    runLog' = runLog,
    endLog' = endLog,
    clock' = clock,
  }

  // The watchers of `r` in both tables.
  pure def watchersOf(dw: Set[(int, int)], w: Set[(int, int)], r: int): Set[int] =
    dw.filter(p => p._2 == r).map(p => p._1).union(w.filter(p => p._2 == r).map(p => p._1))

  // The deliveries one end of `r` makes while `refs` end in
  // registration order: a watcher counts only if it has not ended
  // earlier in the same sequence (a smaller id in `refs`) and is not
  // `r` itself.
  pure def noticesForSeq(dw: Set[(int, int)], w: Set[(int, int)], refs: Set[int], r: int): List[(int, int)] =
    watchersOf(dw, w, r)
      .filter(x => x != r and not(refs.contains(x) and x < r))
      .fold([], (acc, watcher) => acc.append((watcher, r)))

  // Ends `refs` at once: notifies their watchers, drops the delivery
  // registrations of and by them, keeps the `watching` pairs whose
  // target ended (F3), and clears the watching pairs they held.
  action endRefs(refs: Set[int], remainingKeys: Set[(int, int)]): bool = all {
    keepSenderVars,
    registered' = registered.filter(x => not(refs.contains(x))),
    ownedKeys' = remainingKeys,
    terminatedList' = refs.fold(terminatedList, (acc, r) => acc.concat(noticesForSeq(deliveryWatchers, watching, refs, r))),
    endNotices' = refs.fold(endNotices, (acc, r) => acc.concat(noticesForSeq(deliveryWatchers, watching, refs, r))),
    deliveryWatchers' = deliveryWatchers.filter(p => not(refs.contains(p._2)) and not(refs.contains(p._1))),
    watching' = watching.filter(p => not(refs.contains(p._1))),
    mustStayWatching' = mustStayWatching.filter(p => not(refs.contains(p._1)))
      .union(refs.fold(Set(), (s, r) => s.union(watching.filter(p => p._2 == r and not(refs.contains(p._1)))))),
    parentOf' = parentOf,
    aliveActors' = aliveActors,
    actorParent' = actorParent,
    nextRef' = nextRef,
    endLog' = refs.fold(endLog, (acc, r) => acc.append((clock, r))),
    clock' = clock + 1,
    forwarded' = forwarded,
    deadMessages' = deadMessages,
    runLog' = runLog,
  }

  action addRef(parent: int): bool = all {
    keepStopVars,
    stopper == -1,
    nextRef < 8,
    aliveActors.contains(parent),
    lastAction' = AddRef({ parent: parent }),
    keepSenderVars,
    registered' = registered.union(Set(nextRef)),
    parentOf' = parentOf.union(Set((nextRef, parent))),
    ownedKeys' = ownedKeys.union(Set((nextRef, parent))),
    nextRef' = nextRef + 1,
    aliveActors' = aliveActors,
    actorParent' = actorParent,
    deliveryWatchers' = deliveryWatchers,
    watching' = watching,
    terminatedList' = terminatedList,
    endNotices' = endNotices,
    mustStayWatching' = mustStayWatching,
    forwarded' = forwarded,
    deadMessages' = deadMessages,
    runLog' = runLog,
    endLog' = endLog,
    clock' = clock,
  }

  action addRefStep = {
    nondet parent = Set(1, 2).oneOf()
    addRef(parent)
  }

  action removeRefWithKeys(r: int, remainingKeys: Set[(int, int)]): bool = all {
    registered.contains(r),
    lastAction' = RemoveRef({ r: r }),
    endRefs(Set(r), remainingKeys),
    keepStopVars,
  }

  action removeRef(r: int): bool = removeRefWithKeys(r, ownedKeys.filter(p => p._1 != r))

  // Actor 2 names the live occupant of its path. The replay retains its old reference.
  action recreateParentAtSamePath: bool = all {
    registered == Set(),
    aliveActors.contains(2),
    lastAction' = RecreateParentAtSamePath,
    keepRefVars,
    keepStopVars,
  }

  // Children.scala:97-98 compares the registering parent's identity.
  action rejectWrongParent(r: int): bool = all {
    registered.contains(r),
    parentOfRef(parentOf, r) == 2,
    lastAction' = RejectWrongParent({ r: r }),
    keepRefVars,
    keepStopVars,
  }

  // #475: the executor keeps an ownership key after the ref is gone.
  action removeRefBugKeepsOwnedKey(r: int): bool = removeRefWithKeys(r, ownedKeys)

  action removeRefStep = {
    nondet r = registered.oneOf()
    removeRef(r)
  }

  // Stopping an actor stops its child actors (one chain link at a
  // time is enough for the two-actor tree) and every ref they created.
  action stopActor(a: int): bool = all {
    stopper == -1,
    keepStopVars,
    aliveActors.contains(a),
    val children = aliveActors.filter(x => parentOfRef(actorParent, x) == a)
    val stoppedActors = Set(a).union(children)
      .union(aliveActors.filter(x => children.contains(parentOfRef(actorParent, x))))
    val refs = registered.filter(r => stoppedActors.contains(parentOfRef(parentOf, r)))
    all {
      lastAction' = StopActor({ a: a }),
      keepSenderVars,
      registered' = registered.filter(x => not(refs.contains(x))),
      ownedKeys' = ownedKeys.filter(p => not(refs.contains(p._1))),
      terminatedList' = refs.fold(terminatedList, (acc, r) => acc.concat(noticesForSeq(deliveryWatchers, watching, refs, r))),
      endNotices' = refs.fold(endNotices, (acc, r) => acc.concat(noticesForSeq(deliveryWatchers, watching, refs, r))),
      deliveryWatchers' = deliveryWatchers.filter(p => not(refs.contains(p._2)) and not(refs.contains(p._1))),
      watching' = watching.filter(p => not(refs.contains(p._1))),
      mustStayWatching' = mustStayWatching.filter(p => not(refs.contains(p._1)))
        .union(refs.fold(Set(), (s, r) => s.union(watching.filter(p => p._2 == r and not(refs.contains(p._1)))))),
      parentOf' = parentOf,
      aliveActors' = aliveActors.filter(x => not(stoppedActors.contains(x))),
      actorParent' = actorParent,
      nextRef' = nextRef,
      endLog' = refs.fold(endLog, (acc, r) => acc.append((clock, r))),
      clock' = clock + 1,
      forwarded' = forwarded,
      deadMessages' = deadMessages,
      runLog' = runLog,
    }
  }

  action stopActorStep = {
    nondet a = aliveActors.oneOf()
    stopActor(a)
  }

  // The orphan defect: the actor stops but its refs stay registered.
  action stopActorBugOrphan(a: int): bool = all {
    stopper == -1,
    keepStopVars,
    aliveActors.contains(a),
    lastAction' = StopActor({ a: a }),
    keepSenderVars,
    aliveActors' = aliveActors.filter(x => x != a),
    registered' = registered,
    parentOf' = parentOf,
    ownedKeys' = ownedKeys,
    actorParent' = actorParent,
    deliveryWatchers' = deliveryWatchers,
    watching' = watching,
    terminatedList' = terminatedList,
    endNotices' = endNotices,
    mustStayWatching' = mustStayWatching,
    nextRef' = nextRef,
    forwarded' = forwarded,
    deadMessages' = deadMessages,
    runLog' = runLog,
    endLog' = endLog,
    clock' = clock,
  }

  action watchByActor(r: int): bool = all {
    keepStopVars,
    stopper == -1,
    registered.contains(r),
    lastAction' = WatchByActor({ r: r }),
    keepSenderVars,
    deliveryWatchers' = deliveryWatchers.union(Set((Probe, r))),
    registered' = registered,
    parentOf' = parentOf,
    ownedKeys' = ownedKeys,
    aliveActors' = aliveActors,
    actorParent' = actorParent,
    watching' = watching,
    terminatedList' = terminatedList,
    endNotices' = endNotices,
    mustStayWatching' = mustStayWatching,
    nextRef' = nextRef,
    forwarded' = forwarded,
    deadMessages' = deadMessages,
    runLog' = runLog,
    endLog' = endLog,
    clock' = clock,
  }

  action watchByActorStep = {
    nondet r = registered.oneOf()
    watchByActor(r)
  }

  // A function ref registered in the delivery table as the watcher
  // of another ref, as `ActorSystem::watch` with a function ref as
  // the watcher does. Together with `watchByRef`, this is the state
  // in which one watcher sits in both tables: `watchersOf` unions
  // the two sets, so the end is told once, and the one notice is
  // the function table's, whose sender is the ended ref itself
  // (re-review 2, low 3 of #192).
  action watchByRefDelivery(w: int, r: int): bool = all {
    keepStopVars,
    stopper == -1,
    registered.contains(w),
    registered.contains(r),
    lastAction' = WatchByRefDelivery({ w: w, r: r }),
    keepSenderVars,
    deliveryWatchers' = deliveryWatchers.union(Set((w, r))),
    registered' = registered,
    parentOf' = parentOf,
    ownedKeys' = ownedKeys,
    aliveActors' = aliveActors,
    actorParent' = actorParent,
    watching' = watching,
    terminatedList' = terminatedList,
    endNotices' = endNotices,
    mustStayWatching' = mustStayWatching,
    nextRef' = nextRef,
    forwarded' = forwarded,
    deadMessages' = deadMessages,
    runLog' = runLog,
    endLog' = endLog,
    clock' = clock,
  }

  action watchByRefDeliveryStep = {
    nondet w = registered.oneOf()
    nondet r = registered.oneOf()
    watchByRefDelivery(w, r)
  }

  // A function ref watching another ref. Watching a ref that already
  // ended answers with a notice at once, as the code does.
  action watchByRef(w: int, r: int): bool = all {
    keepStopVars,
    stopper == -1,
    registered.contains(w),
    lastAction' = WatchByRef({ w: w, r: r }),
    keepSenderVars,
    watching' = watching.union(Set((w, r))),
    terminatedList' = if (registered.contains(r)) terminatedList else terminatedList.append((w, r)),
    endNotices' = endNotices,
    registered' = registered,
    parentOf' = parentOf,
    ownedKeys' = ownedKeys,
    aliveActors' = aliveActors,
    actorParent' = actorParent,
    deliveryWatchers' = deliveryWatchers,
    mustStayWatching' = mustStayWatching.union(Set((w, r))),
    nextRef' = nextRef,
    forwarded' = forwarded,
    deadMessages' = deadMessages,
    runLog' = runLog,
    endLog' = endLog,
    clock' = clock,
  }

  action watchByRefStep = {
    nondet w = registered.oneOf()
    nondet r = 0.to(7).filter(x => x < nextRef).oneOf()
    watchByRef(w, r)
  }

  action unwatchByRef(w: int, r: int): bool = all {
    keepStopVars,
    stopper == -1,
    lastAction' = UnwatchByRef({ w: w, r: r }),
    keepSenderVars,
    watching' = watching.filter(p => p != (w, r)),
    mustStayWatching' = mustStayWatching.filter(p => p != (w, r)),
    registered' = registered,
    parentOf' = parentOf,
    ownedKeys' = ownedKeys,
    aliveActors' = aliveActors,
    actorParent' = actorParent,
    deliveryWatchers' = deliveryWatchers,
    terminatedList' = terminatedList,
    endNotices' = endNotices,
    nextRef' = nextRef,
    forwarded' = forwarded,
    deadMessages' = deadMessages,
    runLog' = runLog,
    endLog' = endLog,
    clock' = clock,
  }

  action unwatchByRefStep = {
    nondet p = watching.oneOf()
    unwatchByRef(p._1, p._2)
  }

  // A message sent to a ref runs its function only while the ref is
  // registered; a message to an ended ref goes to dead letters. Both
  // outcomes are recorded with the current clock, so the invariant
  // can compare a run against the ref's end. A send from noSender hands
  // the function no sender, as Pekko's `FunctionRef.!` hands on the `null`
  // sender (`ActorRef.scala:868-873`); its dead letter comes from the
  // system's dead letters, as `DeadLetterActorRef.!` puts `deadLetters` in
  // place of the `null` sender (`ActorRef.scala:656-661`, #1720).
  action sendToWith(r: int, fromNoSender: bool, seesNone: bool, deadFromSystem: bool): bool = all {
    keepStopVars,
    stopper == -1,
    lastAction' = SendTo({ r: r, fromNoSender: fromNoSender }),
    forwarded' = if (registered.contains(r)) forwarded + 1 else forwarded,
    deadMessages' = if (registered.contains(r)) deadMessages else deadMessages + 1,
    runLog' = if (registered.contains(r)) runLog.append((clock, r)) else runLog,
    noneSeen' = if (registered.contains(r) and seesNone) noneSeen + 1 else noneSeen,
    deadFromDeadLetters' = if (not(registered.contains(r)) and deadFromSystem) deadFromDeadLetters + 1 else deadFromDeadLetters,
    noSenderRuns' = if (registered.contains(r) and fromNoSender) noSenderRuns + 1 else noSenderRuns,
    noSenderDead' = if (not(registered.contains(r)) and fromNoSender) noSenderDead + 1 else noSenderDead,
    endLog' = endLog,
    clock' = clock + 1,
    registered' = registered,
    parentOf' = parentOf,
    ownedKeys' = ownedKeys,
    aliveActors' = aliveActors,
    actorParent' = actorParent,
    deliveryWatchers' = deliveryWatchers,
    watching' = watching,
    terminatedList' = terminatedList,
    endNotices' = endNotices,
    mustStayWatching' = mustStayWatching,
    nextRef' = nextRef,
  }

  action sendTo(r: int, fromNoSender: bool): bool = sendToWith(r, fromNoSender, fromNoSender, fromNoSender)

  // The defect of #1720: a send from noSender hands the function a stand-in
  // reference that drops what it is sent, and the dead letter of a send to
  // an ended reference names that stand-in instead of the dead letters.
  action sendToBugNoSenderAsAStandIn(r: int, fromNoSender: bool): bool = sendToWith(r, fromNoSender, false, false)

  action sendToStep = {
    nondet r = 0.to(7).filter(x => x < nextRef).oneOf()
    nondet fromNoSender = Set(true, false).oneOf()
    sendTo(r, fromNoSender)
  }

  // The defect that runs the function of a ref that already ended.
  action sendToBugRunsEnded(r: int): bool = all {
    keepStopVars,
    stopper == -1,
    lastAction' = SendTo({ r: r, fromNoSender: false }),
    keepSenderVars,
    forwarded' = forwarded + 1,
    deadMessages' = deadMessages,
    runLog' = runLog.append((clock, r)),
    endLog' = endLog,
    clock' = clock + 1,
    registered' = registered,
    parentOf' = parentOf,
    ownedKeys' = ownedKeys,
    aliveActors' = aliveActors,
    actorParent' = actorParent,
    deliveryWatchers' = deliveryWatchers,
    watching' = watching,
    terminatedList' = terminatedList,
    endNotices' = endNotices,
    mustStayWatching' = mustStayWatching,
    nextRef' = nextRef,
  }

  // One end notifies its watchers twice.
  action removeRefBugDoubleNotify(r: int): bool = all {
    keepStopVars,
    registered.contains(r),
    val notices = noticesForSeq(deliveryWatchers, watching, Set(r), r)
    all {
      lastAction' = RemoveRef({ r: r }),
      keepSenderVars,
      registered' = registered.filter(x => x != r),
      ownedKeys' = ownedKeys.filter(p => p._1 != r),
      terminatedList' = terminatedList.concat(notices).concat(notices),
      endNotices' = endNotices.concat(notices).concat(notices),
      deliveryWatchers' = deliveryWatchers.filter(p => p._2 != r and p._1 != r),
      watching' = watching.filter(p => p._1 != r),
      mustStayWatching' = mustStayWatching.filter(p => p._1 != r)
        .union(watching.filter(p => p._2 == r and p._1 != r)),
      parentOf' = parentOf,
      aliveActors' = aliveActors,
      actorParent' = actorParent,
      nextRef' = nextRef,
      forwarded' = forwarded,
      deadMessages' = deadMessages,
      runLog' = runLog,
      endLog' = endLog.append((clock, r)),
      clock' = clock + 1,
    }
  }

  // The auto-unwatch defect: a notice clears the watching pair.
  action removeRefBugAutoUnwatch(r: int): bool = all {
    keepStopVars,
    registered.contains(r),
    lastAction' = RemoveRef({ r: r }),
    keepSenderVars,
    registered' = registered.filter(x => x != r),
    ownedKeys' = ownedKeys.filter(p => p._1 != r),
    terminatedList' = terminatedList.concat(noticesForSeq(deliveryWatchers, watching, Set(r), r)),
    endNotices' = endNotices.concat(noticesForSeq(deliveryWatchers, watching, Set(r), r)),
    deliveryWatchers' = deliveryWatchers.filter(p => p._2 != r and p._1 != r),
    watching' = watching.filter(p => p._1 != r and p._2 != r),
    mustStayWatching' = mustStayWatching.filter(p => p._1 != r)
      .union(watching.filter(p => p._2 == r and p._1 != r)),
    parentOf' = parentOf,
    aliveActors' = aliveActors,
    actorParent' = actorParent,
    nextRef' = nextRef,
    forwarded' = forwarded,
    deadMessages' = deadMessages,
    runLog' = runLog,
    endLog' = endLog.append((clock, r)),
    clock' = clock + 1,
  }

  // The stepped stop of a parent whose child actors have already ended.
  action beginStop(a: int): bool = all {
    stopper == -1,
    aliveActors.contains(a),
    aliveActors.forall(x => parentOfRef(actorParent, x) != a),
    lastAction' = BeginStop({ a: a }),
    pending' = range(0, 8).foldl([], (acc, r) =>
      if (r < nextRef and registered.contains(r) and parentOfRef(parentOf, r) == a) acc.append(r) else acc),
    stopper' = a,
    // A failure belongs to the stop it ran in: it has been reported, and
    // nothing of it is kept for a later stop (#578).
    failed' = false,
    reported' = false,
    escaped' = escaped,
    keepRefVars,
  }

  action beginStopStep = {
    nondet a = aliveActors.oneOf()
    beginStop(a)
  }

  action advanceStop: bool = all {
    stopper != -1,
    pending.length() > 0,
    lastAction' = StopNextRef,
    pending' = pending.tail(),
    stopper' = stopper,
    failed' = failed,
    reported' = reported,
    escaped' = escaped,
  }

  // The parent's stop skips a reference that a callback already stopped.
  action stopNextRef: bool = all {
    advanceStop,
    if (registered.contains(pending.head()))
      endRefs(Set(pending.head()), ownedKeys.filter(p => p._1 != pending.head()))
    else keepRefVars,
  }

  // The defect of #637: the stop ends a reference of its snapshot again
  // although a callback stopped it first.
  action stopNextRefBugNoClaim: bool = all {
    advanceStop,
    endRefs(Set(pending.head()), ownedKeys.filter(p => p._1 != pending.head())),
  }

  // A termination callback fails while the stop runs. The failure is
  // reported at once, and the stop goes on.
  action callbackFailsWith(report: bool): bool = all {
    stopper != -1,
    not(failed),
    lastAction' = CallbackFails,
    failed' = true,
    reported' = report,
    pending' = pending,
    stopper' = stopper,
    escaped' = escaped,
    keepRefVars,
  }

  action callbackFails: bool = callbackFailsWith(true)

  // The defect of #578: the failure is dropped without a report.
  action callbackFailsBugUnreported: bool = callbackFailsWith(false)

  // The parent ends once every reference of its snapshot is past.
  action finishStop: bool = all {
    stopper != -1,
    pending.length() == 0,
    lastAction' = FinishStop,
    keepSenderVars,
    aliveActors' = aliveActors.exclude(Set(stopper)),
    stopper' = -1,
    pending' = pending,
    failed' = failed,
    reported' = reported,
    escaped' = escaped,
    registered' = registered,
    parentOf' = parentOf,
    ownedKeys' = ownedKeys,
    actorParent' = actorParent,
    deliveryWatchers' = deliveryWatchers,
    watching' = watching,
    terminatedList' = terminatedList,
    endNotices' = endNotices,
    mustStayWatching' = mustStayWatching,
    nextRef' = nextRef,
    forwarded' = forwarded,
    deadMessages' = deadMessages,
    runLog' = runLog,
    endLog' = endLog,
    clock' = clock,
  }

  // The defect of #578: the failure is kept and raised again to the caller
  // once the stop has ended, where Pekko only reports it.
  action escapeBugRethrow: bool = all {
    failed,
    not(escaped),
    stopper == -1,
    lastAction' = Escape,
    escaped' = true,
    pending' = pending,
    stopper' = stopper,
    failed' = failed,
    reported' = reported,
    keepRefVars,
  }

  action step = any {
    init, addRefStep, removeRefStep, stopActorStep,
    watchByActorStep, watchByRefStep, watchByRefDeliveryStep, unwatchByRefStep, sendToStep,
    beginStopStep, stopNextRef, callbackFails, finishStop,
  }

  // The steps `function_ref_stepped_stop_mbt` replays: references, the two
  // kinds of watch, and the stepped stop of a parent, so that a callback
  // stopping a sibling and a callback failing come up often.
  action stoppingStep = any {
    addRefStep, watchByRefStep, watchByActorStep, removeRefStep,
    beginStopStep, stopNextRef, callbackFails, finishStop,
  }

  def endNoticeSet: Set[(int, int)] = endNotices.foldl(Set(), (s, p) => s.union(Set(p)))
  def terminatedSet: Set[(int, int)] = terminatedList.foldl(Set(), (s, p) => s.union(Set(p)))

  val terminatedExactlyOnce = endNotices.length() == endNoticeSet.size()
  val terminatedOnlyAfterEnd = terminatedSet.forall(p => not(registered.contains(p._2)))
  val noForwardAfterRemoval = runLog.foldl(true, (ok, entry) => ok and endLog.foldl(true, (ok2, fin) => ok2 and (fin._2 != entry._2 or fin._1 > entry._1)))
  val watchSurvivesUntilUnwatchOrSelfStop = mustStayWatching.forall(p => watching.contains(p))
  val noOrphanRefs = registered.forall(r => aliveActors.contains(parentOfRef(parentOf, r)))
  val ownedKeysMatchLiveRefs = ownedKeys == parentOf.filter(p => registered.contains(p._1))
  // Each reference ends at most once, however many stops reach it.
  val refEndsOnce = endLog.foldl(Set(), (s, e) => s.union(Set(e._2))).size() == endLog.length()
  // A failure of a callback never reaches the caller that drove the stop (#578).
  val callbackFailureNeverEscapes = not(escaped)
  // A failure of a callback is reported as an `Error` (#578).
  val callbackFailureIsReported = not(failed) or reported
  // A function receives no sender exactly for the sends from noSender (#1720).
  val noSenderReachesTheFunctionAsNone = noneSeen == noSenderRuns
  // A dead letter of a send from noSender comes from the dead letters (#1720).
  val noSenderDeadLetterComesFromDeadLetters = deadFromDeadLetters == noSenderDead
  val invariant =
    terminatedExactlyOnce and terminatedOnlyAfterEnd and noForwardAfterRemoval
      and watchSurvivesUntilUnwatchOrSelfStop and noOrphanRefs
      and ownedKeysMatchLiveRefs and refEndsOnce and callbackFailureNeverEscapes
      and callbackFailureIsReported
      and noSenderReachesTheFunctionAsNone and noSenderDeadLetterComesFromDeadLetters

  run removalNotifiesWatchersExactlyOnceTest =
    init
      .then(addRef(2))
      .then(watchByActor(0))
      .then(removeRef(0))
      .expect(terminatedList == [(Probe, 0)] and registered == Set())

  run removingARefReleasesOnlyItsOwnedKeyTest =
    init
      .then(addRef(2))
      .then(addRef(1))
      .expect(ownedKeys == Set((0, 2), (1, 1)))
      .then(removeRef(0))
      .expect(ownedKeys == Set((1, 1)) and invariant)

  run aDifferentParentCannotRemoveTheRefTest =
    init
      .then(recreateParentAtSamePath)
      .then(addRef(2))
      .then(rejectWrongParent(0))
      .expect(registered == Set(0) and ownedKeys == Set((0, 2)) and invariant)

  run bugRemovalKeepsAnOwnedKeyTest =
    init
      .then(addRef(2))
      .then(removeRefBugKeepsOwnedKey(0))
      .expect(not(ownedKeysMatchLiveRefs))

  run watchingSurvivesTheNoticeUntilUnwatchTest =
    init
      .then(addRef(2))
      .then(addRef(2))
      .then(watchByRef(0, 1))
      .then(watchByRef(0, 1))
      .expect(terminatedList == [] and watching == Set((0, 1)))
      .then(removeRef(1))
      .expect(terminatedList == [(0, 1)] and watching == Set((0, 1)))
      .then(unwatchByRef(0, 1))
      .expect(watching == Set())

  run watchingAnEndedRefRegistersUntilUnwatchTest =
    init
      .then(addRef(2))
      .then(addRef(2))
      .then(removeRef(1))
      .then(watchByRef(0, 1))
      .then(watchByRef(0, 1))
      .expect(invariant and watching == Set((0, 1)) and terminatedList == [(0, 1), (0, 1)])
      .then(unwatchByRef(0, 1))
      .expect(watching == Set())
      .then(watchByRef(0, 1))
      .expect(invariant and watching == Set((0, 1)) and terminatedList == [(0, 1), (0, 1), (0, 1)])

  run watchedThroughBothTablesIsToldOnceTest =
    init
      .then(addRef(2))
      .then(addRef(2))
      .then(watchByRefDelivery(0, 1))
      .then(watchByRef(0, 1))
      .then(removeRef(1))
      .expect(terminatedList == [(0, 1)] and endNotices == [(0, 1)])

  run parentStopEndsRefsThroughTheChainTest =
    init
      .then(addRef(2))
      .then(watchByActor(0))
      .then(stopActor(1))
      .expect(registered == Set() and terminatedList == [(Probe, 0)] and aliveActors == Set())

  run bugDoubleCleanupTest =
    init
      .then(addRef(2))
      .then(watchByActor(0))
      .then(removeRefBugDoubleNotify(0))
      .expect(not(terminatedExactlyOnce))

  run bugAutoUnwatchTest =
    init
      .then(addRef(2))
      .then(addRef(2))
      .then(watchByRef(0, 1))
      .then(removeRefBugAutoUnwatch(1))
      .expect(not(watchSurvivesUntilUnwatchOrSelfStop))

  run bugOrphanRefsTest =
    init
      .then(addRef(2))
      .then(stopActorBugOrphan(2))
      .expect(not(noOrphanRefs))

  run sendToRunsOnlyWhileRegisteredTest =
    init
      .then(addRef(2))
      .then(sendTo(0, false))
      .expect(forwarded == 1 and deadMessages == 0)
      .then(removeRef(0))
      .then(sendTo(0, false))
      .expect(forwarded == 1 and deadMessages == 1 and noForwardAfterRemoval)

  run bugSendToEndedRefTest =
    init
      .then(addRef(2))
      .then(removeRef(0))
      .then(sendToBugRunsEnded(0))
      .expect(not(noForwardAfterRemoval))

  run noSenderReachesTheFunctionAsNoneTest =
    init
      .then(addRef(2))
      .then(sendTo(0, true))
      .expect(forwarded == 1 and noneSeen == 1)
      .then(sendTo(0, false))
      .expect(forwarded == 2 and noneSeen == 1 and invariant)

  run aNoSenderDeadLetterComesFromDeadLettersTest =
    init
      .then(addRef(2))
      .then(removeRef(0))
      .then(sendTo(0, true))
      .expect(deadMessages == 1 and deadFromDeadLetters == 1)
      .then(sendTo(0, false))
      .expect(deadMessages == 2 and deadFromDeadLetters == 1 and invariant)

  run bugNoSenderReachesTheFunctionAsAStandInTest =
    init
      .then(addRef(2))
      .then(sendToBugNoSenderAsAStandIn(0, true))
      .expect(not(noSenderReachesTheFunctionAsNone))

  run bugANoSenderDeadLetterNamesAStandInTest =
    init
      .then(addRef(2))
      .then(removeRef(0))
      .then(sendToBugNoSenderAsAStandIn(0, true))
      .expect(not(noSenderDeadLetterComesFromDeadLetters))

  run parentStopSkipsWatchersThatAlreadyEndedTest =
    init
      .then(addRef(2))
      .then(addRef(2))
      .then(watchByRef(0, 1))
      .then(stopActor(2))
      .expect(terminatedList == [] and registered == Set() and aliveActors == Set(1))

  run parentStopNotifiesWatchersThatEndLaterTest =
    init
      .then(addRef(2))
      .then(addRef(2))
      .then(watchByRef(1, 0))
      .then(stopActor(2))
      .expect(terminatedList == [(1, 0)] and registered == Set())

  // Refs 0 and 1 belong to actor 2, ref 2 to actor 1 and watches ref 1.
  run aCallbackStopsASiblingMidStopAndTheSiblingEndsOnceTest =
    init
      .then(addRef(2))
      .then(addRef(2))
      .then(addRef(1))
      .then(watchByRef(2, 1))
      .then(beginStop(2))
      .then(stopNextRef)
      .then(removeRef(1))
      .then(stopNextRef)
      .then(finishStop)
      .expect(endNotices == [(2, 1)] and endLog.length() == 2 and aliveActors == Set(1) and invariant)

  run bugTheStopEndsASiblingACallbackStoppedTest =
    init
      .then(addRef(2))
      .then(addRef(2))
      .then(addRef(1))
      .then(watchByRef(2, 1))
      .then(beginStop(2))
      .then(stopNextRef)
      .then(removeRef(1))
      .then(stopNextRefBugNoClaim)
      .expect(not(refEndsOnce) and not(terminatedExactlyOnce))

  run aCallbackStopsAnUnwatchedSiblingOnceTest =
    init
      .then(addRef(2))
      .then(addRef(2))
      .then(beginStop(2))
      .then(stopNextRef)
      .then(removeRef(1))
      .then(stopNextRef)
      .then(finishStop)
      .expect(endLog.foldl([], (ended, e) => ended.append(e._2)) == [0, 1] and invariant)

  run aFailedCallbackIsReportedAndTheStopFinishesTest =
    init
      .then(addRef(2))
      .then(addRef(2))
      .then(beginStop(2))
      .then(stopNextRef)
      .then(callbackFails)
      .then(stopNextRef)
      .then(finishStop)
      .expect(reported and not(escaped) and registered == Set() and aliveActors == Set(1) and invariant)

  // Negative control (#578): the failure is raised again to the caller once
  // the stop has ended.
  run bugAFailedCallbackEscapesToTheCallerTest =
    init
      .then(addRef(2))
      .then(addRef(2))
      .then(beginStop(2))
      .then(stopNextRef)
      .then(callbackFails)
      .then(stopNextRef)
      .then(finishStop)
      .then(escapeBugRethrow)
      .expect(not(callbackFailureNeverEscapes) and not(invariant))

  // Negative control (#578): the failure is dropped without a report.
  run bugAFailedCallbackGoesUnreportedTest =
    init
      .then(beginStop(2))
      .then(callbackFailsBugUnreported)
      .expect(not(callbackFailureIsReported) and not(invariant))

  run aNewStopStartsWithoutAFailureTest =
    init
      .then(beginStop(2))
      .then(callbackFails)
      .then(finishStop)
      .then(beginStop(1))
      .expect(not(failed) and not(reported) and not(escaped) and invariant)
}
