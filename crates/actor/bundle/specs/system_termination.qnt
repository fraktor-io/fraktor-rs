// spec-kind: interface
// One initialized leaf owns a live function ref. Its postStop records entry
// and tells the ref once. Individual stop and system shutdown share this finish.
//
// The system also ends when its root guardian or /system fails. Then /system
// stops first and /user after it: the root guardian stops a failed child and
// stops itself once a watched child has ended (ActorRefProvider.scala:325-328,
// :525-529, :617-618), and /system does not tell its hooks.
//
// Once the root has ended, the termination callbacks run once each, in the
// reverse of their registration, and `whenTerminated` completes after the
// last one (ActorSystem.scala:1031-1033, :1335-1363). It fails only when the
// root guardian failed (ActorRefProvider.scala:483-488). A registration made
// after the callbacks have run is refused.
//
// A refused callback never runs. The system drops it once it has let go of
// its executor, so a capture whose `Drop` calls the system back returns
// (#1414). Pekko has no counterpart: the JVM collects the refused callback.
// The model logs `disposed:` and the name when that `Drop` has returned,
// before the caller sees the refusal.
//
// User code that the system calls can call the system back (#688, #689,
// #1288). `region` is the call it is in: the leaf's `receive`, which runs
// while a drive holds the permit, or the termination callbacks. A
// `terminate()` from the `receive` only starts the end: it stops the user
// guardian, whose stop reaches the caller after its message
// (ActorSystem.scala:1120-1148, dispatch/Mailbox.scala:287-290), so the end
// runs once the `receive` has returned. A `registerOnTermination` from a
// callback is refused: the callbacks start once the root has ended, and
// `TerminationCallbacks.add` refuses from then on (ActorSystem.scala:1335-1363).
//
// A `terminate()` from outside every call into user code only starts the end
// too: Pekko's `terminate()` asks the user guardian to stop and returns
// (ActorSystem.scala:1120-1148), and the dispatcher's threads end the actors
// afterwards. The port's caller drives the system, so `terminateStarts`
// starts the end and returns with nothing ended, and `driveEnd` is the drive
// that runs it (item 2226, S4).
module system_termination {
  type Request = Idle | Individual | System | SystemFailure | RootFailure
  pure val events = Set("leaf", "sibling", "parent", "user", "systemChild", "system", "root")
  pure val systemEvents = Set("systemChild", "system", "root")
  pure val allHooks = Set("hookA", "hookB")
  pure val allCallbacks = Set("cbA", "cbB", "cbC")
  pure val refusal = Map("cbA" -> "refused:cbA", "cbB" -> "refused:cbB", "cbC" -> "refused:cbC")
  pure val disposal = Map("cbA" -> "disposed:cbA", "cbB" -> "disposed:cbB", "cbC" -> "disposed:cbC")
  // The calls into user code from which the model calls the system back.
  pure val regions = Set("none", "receive", "callbacks")
  // The entries a drive of the leaf's `receive` writes; it runs before any end.
  pure val driveEntries = Set("receive", "receiveReturns")
  pure def failure(r: Request): bool = r == SystemFailure or r == RootFailure
  pure def systemFirst(r: Request): bool = failure(r)
  pure val failurePredecessors = Map(
    "systemChild" -> Set(), "system" -> Set("systemChild"), "leaf" -> Set("system"),
    "sibling" -> Set("system"), "parent" -> Set("leaf", "sibling"), "user" -> Set("parent"),
    "root" -> Set("user"),
  )
  pure val normalPredecessors = Map(
    "parent" -> Set("leaf", "sibling"), "user" -> Set("parent"),
    "systemChild" -> Set("user"), "system" -> Set("systemChild"),
    "root" -> Set("system"), "leaf" -> Set(), "sibling" -> Set(),
  )
  pure def predecessors(r: Request, e: str): Set[str] =
    (if (systemFirst(r)) failurePredecessors else normalPredecessors).get(e)

  var requested: Request
  var log: List[str]
  // Set of entries in `log`, and whether an end entry was logged before
  // `receiveReturns` after a `drive` started; kept in sync with `log` so
  // Apalache can check guards and `receiveReentryInvariant` without scanning
  // the symbolic sequence `log`.
  var seen: Set[str]
  var endedBeforeReturn: bool
  var hooks: Set[str]
  // Registration requests processed while the guardian is active.
  var registrations: Set[str]
  // The hooks that have stopped.
  var dead: Set[str]
  var sgPhase: str
  // The termination callbacks, in the order they were registered.
  var callbacks: List[str]
  var callbackSet: Set[str]
  var callbacksRan: bool
  // The outcome of `whenTerminated`: "" while it is pending, "ok" or "failed".
  var outcome: str
  // The call into user code that is running: "none", "receive" or "callbacks".
  var region: str
  // An end that `terminate()` reserved from inside the `receive`.
  var reserved: bool
  // #1927: whether `leaf` has a pending deferred reply from
  // `stop_and_reply_after_termination`, and the sender observed when flushed.
  var deferredReplyPending: bool
  var deferredReplySender: str
  val closed = seen.contains("closeRef")
  val hookRan = seen.contains("postStop")
  val userFinished = seen.contains("user")
  pure def logged(l: List[str], e: str): bool = l.indices().exists(i => l[i] == e)
  pure def before(l: List[str], a: str, b: str): bool =
    l.indices().exists(i => l.indices().exists(j => i < j and l[i] == a and l[j] == b))
  val inUnreturnedReceive = seen.contains("receive") and not(seen.contains("receiveReturns"))
  action keepLogMeta = all { seen' = seen, endedBeforeReturn' = endedBeforeReturn }
  action keepRegistrations = registrations' = registrations
  action keepEnd = all { callbacks' = callbacks, callbackSet' = callbackSet, callbacksRan' = callbacksRan, outcome' = outcome }
  action keepRegion = all { region' = region, reserved' = reserved }
  action keepDeferred = all {
    deferredReplyPending' = deferredReplyPending, deferredReplySender' = deferredReplySender,
  }
  action init = all {
    requested' = Idle, log' = [], seen' = Set(), endedBeforeReturn' = false,
    hooks' = Set(), registrations' = Set(), dead' = Set(), sgPhase' = "active",
    callbacks' = [], callbackSet' = Set(), callbacksRan' = false, outcome' = "",
    region' = "none", reserved' = false,
    deferredReplyPending' = false, deferredReplySender' = "",
  }
  // A failure of the root guardian or of /system stops /system at once,
  // without telling its hooks.
  action request(r: Request): bool = all {
    requested == Idle, r != Idle, region == "none", not(reserved),
    requested' = r, log' = log, keepLogMeta, dead' = dead, keepRegistrations, keepEnd, keepRegion, keepDeferred,
    hooks' = if (failure(r)) Set() else hooks,
    sgPhase' = if (failure(r)) "stopped" else sgPhase,
  }
  action postStop = all {
    requested != Idle, not(hookRan),
    not(systemFirst(requested)) or seen.contains("system"),
    // An ordinary tell invokes the handler synchronously while the ref is open.
    log' = if (closed) log.append("postStop") else log.append("postStop").append("handler"),
    seen' = if (closed) seen.union(Set("postStop")) else seen.union(Set("postStop", "handler")),
    endedBeforeReturn' = (endedBeforeReturn or inUnreturnedReceive),
    requested' = requested, hooks' = hooks, sgPhase' = sgPhase, dead' = dead, keepRegistrations, keepEnd, keepRegion,
    keepDeferred,
  }
  action closeRef = all {
    requested != Idle, hookRan, not(closed),
    log' = log.append("closeRef"), seen' = seen.union(Set("closeRef")), endedBeforeReturn' = endedBeforeReturn,
    requested' = requested, hooks' = hooks, sgPhase' = sgPhase, dead' = dead,
    keepRegistrations, keepEnd, keepRegion, keepDeferred,
  }
  action registerHook(h: str): bool = all {
    sgPhase == "active",
    allHooks.contains(h), not(dead.contains(h)),
    registrations' = registrations.union(Set(h)),
    hooks' = hooks.union(Set(h)), dead' = dead,
    sgPhase' = sgPhase, requested' = requested, log' = log, keepLogMeta, keepEnd, keepRegion, keepDeferred,
  }
  action hookDieBeforeUser(h: str): bool = all {
    sgPhase == "active",
    hooks.contains(h),
    hooks' = hooks.exclude(Set(h)), dead' = dead.union(Set(h)),
    sgPhase' = sgPhase, requested' = requested, log' = log, keepLogMeta, keepRegistrations, keepEnd, keepRegion, keepDeferred,
  }
  action enterSgTerminating = all {
    requested == System,
    userFinished,
    sgPhase == "active",
    sgPhase' = if (hooks.size() == 0) "stopped" else "terminating",
    hooks' = hooks, requested' = requested, log' = log, keepLogMeta, dead' = dead, keepRegistrations, keepEnd, keepRegion,
    keepDeferred,
  }
  action hookFinish(h: str): bool = all {
    sgPhase == "terminating",
    hooks.contains(h),
    hooks' = hooks.exclude(Set(h)), dead' = dead,
    sgPhase' = sgPhase, requested' = requested, log' = log, keepLogMeta, keepRegistrations, keepEnd, keepRegion, keepDeferred,
  }
  // A hook that stops while the system guardian waits for it counts as done:
  // `terminating` takes its `Terminated` as it takes `TerminationHookDone`
  // (ActorRefProvider.scala:363-371).
  action hookDieWhileWaiting(h: str): bool = all {
    sgPhase == "terminating",
    hooks.contains(h),
    hooks' = hooks.exclude(Set(h)), dead' = dead.union(Set(h)),
    sgPhase' = sgPhase, requested' = requested, log' = log, keepLogMeta, keepRegistrations, keepEnd, keepRegion, keepDeferred,
  }
  // ActorSystem.stop of a child of /system sends it StopChild. The system
  // guardian handles StopChild only in `receive`; while it waits for the hooks
  // (`terminating`) the message is unhandled and the child stays alive
  // (ActorRefProvider.scala:345-366).
  action stopSystemChild = all {
    sgPhase == "terminating",
    hooks' = hooks, sgPhase' = sgPhase, requested' = requested, log' = log, dead' = dead,
    keepLogMeta, keepRegistrations, keepEnd, keepRegion, keepDeferred,
  }
  action completeSgHooks = all {
    sgPhase == "terminating",
    hooks.size() == 0,
    sgPhase' = "stopped",
    hooks' = hooks, requested' = requested, log' = log, keepLogMeta, dead' = dead, keepRegistrations, keepEnd, keepRegion,
    keepDeferred,
  }
  action finish(e: str): bool = all {
    requested != Idle, requested != Individual or e == "leaf",
    e != "leaf" or closed,
    not(systemEvents.contains(e)) or sgPhase == "stopped",
    not(seen.contains(e)),
    predecessors(requested, e).subseteq(seen),
    log' = log.append(e), seen' = seen.union(Set(e)),
    endedBeforeReturn' = (endedBeforeReturn or inUnreturnedReceive),
    requested' = requested, hooks' = hooks, sgPhase' = sgPhase,
    dead' = if (e == "systemChild") allHooks else dead,
    keepRegistrations, keepEnd, keepRegion, keepDeferred,
  }
  // `registerOnTermination`: refused once the callbacks have run. The
  // refused callback is dropped before the refusal returns.
  action register(c: str): bool = all {
    allCallbacks.contains(c), not(callbackSet.contains(c)),
    not(seen.contains(refusal.get(c))),
    callbacks' = if (callbacksRan) callbacks else callbacks.append(c),
    log' = if (callbacksRan) log.append(disposal.get(c)).append(refusal.get(c)) else log,
    callbackSet' = if (callbacksRan) callbackSet else callbackSet.union(Set(c)),
    seen' = if (callbacksRan) seen.union(Set(disposal.get(c), refusal.get(c))) else seen,
    endedBeforeReturn' = endedBeforeReturn,
    requested' = requested, hooks' = hooks, dead' = dead, sgPhase' = sgPhase,
    callbacksRan' = callbacksRan, outcome' = outcome, keepRegistrations, keepRegion, keepDeferred,
  }
  action registerCallback(c: str): bool = all { region == "none", register(c) }
  // The callbacks run once the root has ended, the last registered first.
  // They return before `whenTerminated` completes.
  action runCallbacks = all {
    seen.contains("root"), not(callbacksRan), region == "none",
    log' = log.concat(callbacks.foldl([], (reversed, c) => [c].concat(reversed))),
    seen' = seen.union(callbackSet), endedBeforeReturn' = endedBeforeReturn,
    callbacksRan' = true, region' = "callbacks", reserved' = reserved,
    requested' = requested, hooks' = hooks, dead' = dead, sgPhase' = sgPhase,
    callbacks' = callbacks, callbackSet' = callbackSet, outcome' = outcome, keepRegistrations, keepDeferred,
  }
  action callbacksReturn = all {
    region == "callbacks",
    region' = "none", reserved' = reserved,
    requested' = requested, log' = log, keepLogMeta, hooks' = hooks, dead' = dead, sgPhase' = sgPhase,
    keepRegistrations, keepEnd, keepDeferred,
  }
  action completeWhenTerminated = all {
    callbacksRan, outcome == "", region == "none",
    outcome' = if (requested == RootFailure) "failed" else "ok",
    log' = log.append("whenTerminated"), seen' = seen.union(Set("whenTerminated")),
    endedBeforeReturn' = (endedBeforeReturn or inUnreturnedReceive),
    requested' = requested, hooks' = hooks, dead' = dead, sgPhase' = sgPhase,
    callbacks' = callbacks, callbackSet' = callbackSet, callbacksRan' = callbacksRan,
    keepRegistrations, keepRegion, keepDeferred,
  }
  // A drive delivers a message to the leaf while nothing has ended. Its
  // `receive` runs while the drive holds the permit.
  action drive = all {
    region == "none", requested == Idle, not(reserved), not(seen.contains("receive")),
    region' = "receive", reserved' = reserved, log' = log.append("receive"),
    seen' = seen.union(Set("receive")),
    endedBeforeReturn' = (endedBeforeReturn or seen.intersect(endEntries) != Set()),
    requested' = requested, hooks' = hooks, dead' = dead, sgPhase' = sgPhase, keepRegistrations, keepEnd,
    keepDeferred,
  }
  // `terminate()` from the `receive` reserves the end and returns.
  action reenterTerminate = all {
    region == "receive", not(reserved),
    reserved' = true, region' = region,
    requested' = requested, log' = log, keepLogMeta, hooks' = hooks, dead' = dead, sgPhase' = sgPhase,
    keepRegistrations, keepEnd, keepDeferred,
  }
  // Before #708: `terminate()` from the `receive` ends the system on the
  // spot, while the `receive` still runs. It is not a `step`.
  action reenterTerminateBugAtOnce = all {
    region == "receive", not(reserved),
    requested' = System, region' = region, reserved' = reserved,
    log' = log, keepLogMeta, hooks' = hooks, dead' = dead, sgPhase' = sgPhase, keepRegistrations, keepEnd, keepDeferred,
  }
  // `registerOnTermination` from the `receive` or from a callback.
  action reenterRegister(c: str): bool = all { region != "none", register(c) }
  // A registration from a callback that is accepted. It is not a `step`.
  action reenterRegisterBugAccepted(c: str): bool = all {
    region == "callbacks", allCallbacks.contains(c), not(callbackSet.contains(c)),
    callbacks' = callbacks.append(c), callbackSet' = callbackSet.union(Set(c)),
    log' = log, keepLogMeta, requested' = requested, hooks' = hooks, dead' = dead, sgPhase' = sgPhase,
    callbacksRan' = callbacksRan, outcome' = outcome, keepRegistrations, keepRegion, keepDeferred,
  }
  // Before #1414: the refused callback is dropped while the system holds its
  // executor, so a `Drop` that calls the system back never returns and the
  // caller never sees the refusal. It is not a `step`.
  action registerCallbackBugDroppedInTheLock(c: str): bool = all {
    region == "none", callbacksRan, allCallbacks.contains(c), not(seen.contains(refusal.get(c))),
    callbacks' = callbacks, callbackSet' = callbackSet,
    log' = log.append(refusal.get(c)), seen' = seen.union(Set(refusal.get(c))),
    endedBeforeReturn' = endedBeforeReturn,
    requested' = requested, hooks' = hooks, dead' = dead, sgPhase' = sgPhase,
    callbacksRan' = callbacksRan, outcome' = outcome, keepRegistrations, keepRegion, keepDeferred,
  }
  action release = all {
    region == "receive",
    region' = "none", reserved' = reserved, log' = log.append("receiveReturns"),
    seen' = seen.union(Set("receiveReturns")), endedBeforeReturn' = endedBeforeReturn,
    requested' = requested, hooks' = hooks, dead' = dead, sgPhase' = sgPhase, keepRegistrations, keepEnd,
    keepDeferred,
  }
  // `terminate()` from outside: the end starts, and nothing has ended yet.
  action terminateStarts = request(System)
  // The caller drives the system, and the end runs. The model takes the
  // end's own steps after it.
  action driveEnd = all {
    requested != Idle, region == "none",
    requested' = requested, log' = log, keepLogMeta, hooks' = hooks, dead' = dead, sgPhase' = sgPhase,
    keepRegistrations, keepEnd, keepRegion, keepDeferred,
  }
  // The drive takes the reserved end once the `receive` has returned.
  action settleReserved = all {
    region == "none", reserved, requested == Idle,
    requested' = System, reserved' = false, region' = region,
    log' = log, keepLogMeta, hooks' = hooks, dead' = dead, sgPhase' = sgPhase, keepRegistrations, keepEnd, keepDeferred,
  }
  // #1927: `leaf` handles a message by calling
  // `stop_and_reply_after_termination(receiver, "done")`.
  action requestDeferredReply = all {
    requested == Idle, region == "none", not(reserved),
    not(deferredReplyPending), deferredReplySender == "",
    requested' = Individual,
    deferredReplyPending' = true, deferredReplySender' = deferredReplySender,
    log' = log, keepLogMeta, hooks' = hooks, dead' = dead, sgPhase' = sgPhase,
    keepRegistrations, keepEnd, keepRegion,
  }
  // Flushes the deferred reply once `leaf` has finished terminating.
  // Mirrors `future pipeTo replyTo` inside the actor (`Actor.scala:518`,
  // `PipeToSupport.scala:31`): the recipient observes `leaf` as `sender()`.
  action flushDeferredReply = all {
    deferredReplyPending,
    seen.contains("leaf"),
    deferredReplyPending' = false,
    deferredReplySender' = "leaf",
    log' = log.append("deferredReply:leaf"), seen' = seen.union(Set("deferredReply:leaf")),
    endedBeforeReturn' = endedBeforeReturn,
    requested' = requested, hooks' = hooks, dead' = dead, sgPhase' = sgPhase,
    keepRegistrations, keepEnd, keepRegion,
  }
  // Before #1927: `flush_deferred_replies` passed `reply_to` itself as the
  // sender, so the recipient observed itself instead of the stopped actor.
  // It is not a `step`.
  action flushDeferredReplyBugRecipientAsSender = all {
    deferredReplyPending,
    seen.contains("leaf"),
    deferredReplyPending' = false,
    deferredReplySender' = "receiver",
    log' = log.append("deferredReply:receiver"), seen' = seen.union(Set("deferredReply:receiver")),
    endedBeforeReturn' = endedBeforeReturn,
    requested' = requested, hooks' = hooks, dead' = dead, sgPhase' = sgPhase,
    keepRegistrations, keepEnd, keepRegion,
  }
  action step = any {
    request(Individual), request(System), request(SystemFailure), request(RootFailure),
    requestDeferredReply, flushDeferredReply,
    postStop, closeRef, enterSgTerminating, stopSystemChild, completeSgHooks,
    runCallbacks, callbacksReturn, completeWhenTerminated,
    drive, reenterTerminate, release, settleReserved, terminateStarts, driveEnd,
    nondet c = allCallbacks.oneOf()
    register(c),
    nondet h = allHooks.oneOf()
    any { registerHook(h), hookDieBeforeUser(h), hookFinish(h), hookDieWhileWaiting(h) },
    nondet e = events.oneOf()
    finish(e),
  }
  pure val endEntries = events.union(Set("postStop", "whenTerminated"))
  pure def noEndBeforeReturn(l: List[str]): bool =
    l.foldl({ returned: false, ok: true }, (acc, e) =>
      if (e == "receiveReturns") { returned: true, ok: acc.ok }
      else if (endEntries.contains(e)) { returned: acc.returned, ok: acc.ok and acc.returned }
      else acc
    ).ok
  // An end that the `receive` started runs after the `receive` returns.
  val endAfterTheReceive = all {
    region == "receive" implies requested == Idle,
    not(endedBeforeReturn),
  }
  // Every accepted callback has run once the callbacks have started: a
  // registration from a callback is refused.
  val registrationClosedInCallbacks = callbacksRan implies callbacks.indices().forall(i => logged(log, callbacks[i]))
  // A refused callback has been dropped, and its `Drop` has returned, by the
  // time the caller sees the refusal (#1414).
  val refusedCallbackDropped =
    allCallbacks.forall(c => logged(log, refusal.get(c)) implies before(log, disposal.get(c), refusal.get(c)))
  // #1927: a deferred reply from `stop_and_reply_after_termination` names the
  // stopped actor (`leaf`) as its sender, never the recipient (`receiver`).
  val InvDeferredReplySenderIsStoppedActor: bool =
    deferredReplySender != "" implies (
      deferredReplySender == "leaf" and seen.contains("leaf")
    )
  // The part of `invariant` about a call back from the `receive`, in the
  // operators `quint verify` takes (#1288). The callbacks run only after
  // thirteen steps, deeper than `quint verify` ends in time, so
  // `registrationClosedInCallbacks` is checked by the runs and the simulation.
  val receiveReentryInvariant = all {
    regions.contains(region),
    reserved implies requested == Idle,
    endAfterTheReceive,
    InvDeferredReplySenderIsStoppedActor,
  }
  val invariant = all {
    receiveReentryInvariant,
    seen == log.foldl(Set(), (s, e) => s.union(Set(e))),
    callbackSet == callbacks.foldl(Set(), (s, c) => s.union(Set(c))),
    logged(log, "receive") implies noEndBeforeReturn(log),
    region == "callbacks" implies callbacksRan,
    registrationClosedInCallbacks,
    refusedCallbackDropped,
    sgPhase == "active" or sgPhase == "terminating" or sgPhase == "stopped",
    sgPhase == "active" implies hooks == registrations.exclude(dead),
    sgPhase == "terminating" implies (requested == System and userFinished),
    sgPhase == "stopped" implies (hooks.size() == 0 and (failure(requested) or (requested == System and userFinished))),
    hooks.forall(h => not(dead.contains(h))),
    (requested == SystemFailure or requested == RootFailure) implies
      (logged(log, "user") implies before(log, "system", "user")),
    outcome != "" implies (callbacksRan and (outcome == "failed") == (requested == RootFailure)),
    callbacksRan implies callbacks.indices().forall(i => callbacks.indices().forall(j =>
      i < j implies before(log, callbacks[j], callbacks[i]))),
    log.indices().forall(i => all {
      requested != Idle or driveEntries.contains(log[i]),
      (0.to(i - 1)).forall(j => log[j] != log[i]),
      events.contains(log[i]) implies
        predecessors(requested, log[i]).forall(p => (0.to(i - 1)).exists(j => log[j] == p)),
      systemEvents.contains(log[i]) implies (sgPhase == "stopped" and hooks.size() == 0),
      log[i] == "closeRef" implies (0.to(i - 1)).exists(j => log[j] == "handler"),
      log[i] == "handler" implies (i > 0 and log[i - 1] == "postStop"),
      log[i] == "leaf" implies (0.to(i - 1)).exists(j => log[j] == "closeRef"),
    }),
  }
  val pending = requested != Idle and log.length() == 0
  val complete = outcome != ""
  val individualComplete = requested == Individual and log == ["postStop", "handler", "closeRef", "leaf"]
  val siblingFirst = log.length() > 0 and log[0] == "sibling"
  run individualTest = init.then(request(Individual)).then(postStop).then(closeRef)
    .then(finish("leaf")).expect(individualComplete and invariant)
  run ordinaryTest = init
    .then(registerCallback("cbA")).then(registerCallback("cbB"))
    .then(request(System)).then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(enterSgTerminating)
    .then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).then(runCallbacks).then(callbacksReturn).then(completeWhenTerminated)
    .then(registerCallback("cbC"))
    .expect(complete and outcome == "ok" and invariant
      and log.slice(log.length() - 5, log.length()) == ["cbB", "cbA", "whenTerminated", "disposed:cbC", "refused:cbC"])
  // `terminate()` returns before anything has ended; the drive after it runs
  // the end, as Pekko's dispatcher does after `terminate()` returns.
  run terminateStartsOnlyTest = init
    .then(registerCallback("cbA"))
    .then(terminateStarts).expect(pending and not(complete) and invariant)
    .then(driveEnd).then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(enterSgTerminating)
    .then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).then(runCallbacks).then(callbacksReturn).then(completeWhenTerminated)
    .expect(complete and outcome == "ok" and invariant)
  run terminationHooksTest = init
    .then(registerHook("hookA")).then(registerHook("hookB"))
    .then(request(System)).then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(enterSgTerminating)
    .then(hookFinish("hookA")).then(hookFinish("hookB")).then(completeSgHooks)
    .then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).then(runCallbacks).then(callbacksReturn).then(completeWhenTerminated)
    .expect(complete and invariant)
  run hookDiedBeforeUserTest = init
    .then(registerHook("hookA")).then(registerHook("hookB"))
    .then(hookDieBeforeUser("hookA"))
    .then(request(System)).then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(enterSgTerminating)
    .then(hookFinish("hookB")).then(completeSgHooks)
    .then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).then(runCallbacks).then(callbacksReturn).then(completeWhenTerminated)
    .expect(complete and invariant)
  run hookDiedWhileWaitingTest = init
    .then(registerHook("hookA")).then(registerHook("hookB"))
    .then(request(System)).then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(enterSgTerminating)
    .then(hookFinish("hookA")).then(hookDieWhileWaiting("hookB")).then(completeSgHooks)
    .then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).then(runCallbacks).then(callbacksReturn).then(completeWhenTerminated)
    .expect(complete and invariant)
  run duplicateHookRegistrationTest = init
    .then(registerHook("hookA")).then(registerHook("hookA"))
    .then(request(System)).then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(enterSgTerminating)
    .then(hookFinish("hookA")).then(completeSgHooks)
    .then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).then(runCallbacks).then(callbacksReturn).then(completeWhenTerminated)
    .expect(complete and invariant)
  run stopChildWhileWaitingTest = init
    .then(registerHook("hookA"))
    .then(request(System)).then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(enterSgTerminating).then(stopSystemChild)
    .then(hookFinish("hookA")).then(completeSgHooks)
    .then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).then(runCallbacks).then(callbacksReturn).then(completeWhenTerminated)
    .expect(complete and invariant)
  run systemFailureTest = init
    .then(registerCallback("cbA")).then(registerCallback("cbB")).then(registerHook("hookA"))
    .then(request(SystemFailure))
    .then(finish("systemChild")).then(finish("system"))
    .then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(finish("root")).then(runCallbacks).then(callbacksReturn).then(completeWhenTerminated)
    .expect(complete and outcome == "ok" and invariant)
  run rootFailureTest = init
    .then(registerCallback("cbA")).then(registerCallback("cbB")).then(registerHook("hookA"))
    .then(request(RootFailure))
    .then(finish("systemChild")).then(finish("system"))
    .then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(finish("root")).then(runCallbacks).then(callbacksReturn).then(completeWhenTerminated)
    .expect(complete and outcome == "failed" and invariant)
  // #688, #708: an actor's `receive` registers a callback and calls
  // `terminate()`. The end waits for the `receive` to return; a callback
  // that registers another is refused.
  run terminateFromReceiveTest = init
    .then(registerCallback("cbA"))
    .then(drive).then(reenterRegister("cbB")).then(reenterTerminate).then(release).then(settleReserved)
    .then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(enterSgTerminating)
    .then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).then(runCallbacks).then(reenterRegister("cbC")).then(callbacksReturn)
    .then(completeWhenTerminated)
    .expect(complete and outcome == "ok" and invariant and log == [
      "receive", "receiveReturns", "postStop", "handler", "closeRef", "leaf", "sibling", "parent", "user",
      "systemChild", "system", "root", "cbB", "cbA", "disposed:cbC", "refused:cbC", "whenTerminated",
    ])
  // Before #708: `terminate()` from the `receive` ends the system on the
  // spot, and the caller's `postStop` runs before its `receive` returns.
  run terminateAtOnceInTheReceiveTest = init
    .then(drive).then(reenterTerminateBugAtOnce).expect(not(endAfterTheReceive) and not(invariant))
    .then(postStop).expect(endedBeforeReturn and not(endAfterTheReceive) and not(invariant))
  // A callback registers another, and the registration is accepted: the
  // new callback never runs.
  run registerFromACallbackTest = init
    .then(registerCallback("cbA")).then(request(System)).then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(enterSgTerminating)
    .then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).then(runCallbacks)
    .then(reenterRegisterBugAccepted("cbB")).expect(not(registrationClosedInCallbacks) and not(invariant))
  // Before #1414: a registration after the end is refused, but the refused
  // callback's `Drop` never returned.
  run refusedCallbackDroppedInTheLockTest = init
    .then(request(System)).then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(enterSgTerminating)
    .then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).then(runCallbacks).then(callbacksReturn).then(completeWhenTerminated)
    .then(registerCallbackBugDroppedInTheLock("cbC")).expect(not(refusedCallbackDropped) and not(invariant))
  // #1927: `stop_and_reply_after_termination` sends its reply after `leaf`
  // terminates and names `leaf` (not the recipient) as `sender()`.
  run deferredReplySenderTest = init
    .then(requestDeferredReply).then(postStop).then(closeRef)
    .then(finish("leaf")).then(flushDeferredReply)
    .expect(invariant and InvDeferredReplySenderIsStoppedActor
      and deferredReplySender == "leaf"
      and log == ["postStop", "handler", "closeRef", "leaf", "deferredReply:leaf"])
  // Before #1927: `flush_deferred_replies` named the recipient itself as
  // `sender()`, violating `InvDeferredReplySenderIsStoppedActor`.
  run deferredReplyRecipientAsSenderTest = init
    .then(requestDeferredReply).then(postStop).then(closeRef)
    .then(finish("leaf")).then(flushDeferredReplyBugRecipientAsSender)
    .expect(not(InvDeferredReplySenderIsStoppedActor) and not(invariant))
}
