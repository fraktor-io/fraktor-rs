// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// The failure to adapt a message (#2316), modeling the contract of Pekko v2.0.0:
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:202-222`
//   (`withSafelyAdapted`: a failing adapter function is handed to the
//   behavior as the signal `MessageAdaptionFailure`, and the adapted message
//   is not delivered)
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/BehaviorImpl.scala:73-76`
//   (`unhandledSignal`: a behavior that leaves `MessageAdaptionFailure`
//   unhandled throws its cause, so supervision handles the failure)
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/scaladsl/adapter/package.scala:111-130`
//   (`spawnAnonymous` and `spawn` of a classic context wrap the behavior in
//   `Behaviors.supervise(..).onFailure(SupervisorStrategy.stop)` with
//   `rethrowTypedFailure = false`: anonymous or named, the child stops
//   without failing to its classic parent)
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/MessageAndSignals.scala:123-127`
//
// Written from the contract, not from the Rust code. One typed child is
// started either by a classic parent through the adapter (`Anonymous` or
// `Named`) or by a typed parent (`FromTyped`, not supervised, whose failure
// goes to the parent, which stops a typed child). The classic parent's
// decider answers `Restart`, the classic default, and records that it was
// consulted. The child's behavior leaves `MessageAdaptionFailure` unhandled
// (`Default`), handles it and keeps running (`Handles`), or handles it by
// telling itself a message from inside the signal (`Reenters`). A message of
// another type sent to the child is a failure to adapt as well. Each action
// is one delivery the system is driven through to rest.
//
// Three Rust-specific abnormal transitions are part of the contract:
// - in-flight/deferred (`failThenTell`): an adapted message queued behind
//   the failure is handled only when the child is still running after it;
// - an unexecuted `Drop` (`failThroughDroppedRef`): the adapter reference
//   dropped before the system runs, with the panic payload dropped while the
//   failure unwinds, still hands the failure to the behavior;
// - callback re-entrance (`Reenters`): the signal handler tells the child
//   itself a message, which the child handles after the signal.
//
// Scope & check size: bounded by `max_steps` in
// `quint-verify/message_adaption_failure.json`.
module message_adaption_failure {
  pure val Absent = "absent"
  pure val Running = "running"
  pure val Stopped = "stopped"

  pure val NoOrigin = "none"
  pure val Anonymous = "anonymous"
  pure val Named = "named"
  pure val FromTyped = "typed"
  pure val Origins = Set(Anonymous, Named, FromTyped)

  pure val Default = "default"
  pure val Handles = "handles"
  pure val Reenters = "reenters"
  pure val Modes = Set(Default, Handles, Reenters)

  pure val AdapterFails = "adapter"
  pure val WrongType = "wrong-type"
  pure val Failures = Set(AdapterFails, WrongType)

  // Observed by the MBT replay.
  var status: str
  var starts: int
  var consulted: bool
  var handled: List[str]
  var signals: List[str]
  // The contract's bookkeeping.
  var origin: str
  var mode: str
  var failures: int
  var handledWhileStopped: int

  pure def signalOf(failure: str): str =
    if (failure == AdapterFails) "MessageAdaptionFailure(adapter)" else "MessageAdaptionFailure(wrong-type)"

  // Whether the behavior keeps running after it is signalled.
  pure def survives(mode: str): bool = mode != Default

  // Whether a failure the behavior leaves unhandled reaches the parent: only
  // a child a typed parent started is not supervised through the adapter.
  pure def failsToParent(origin: str): bool = origin == FromTyped

  action init = all {
    status' = Absent,
    starts' = 0,
    consulted' = false,
    handled' = [],
    signals' = [],
    origin' = NoOrigin,
    mode' = Default,
    failures' = 0,
    handledWhileStopped' = 0,
  }

  action spawn(from: str, behaving: str): bool = all {
    status == Absent,
    Origins.contains(from),
    Modes.contains(behaving),
    status' = Running,
    starts' = 1,
    origin' = from,
    mode' = behaving,
    consulted' = consulted,
    handled' = handled,
    signals' = signals,
    failures' = failures,
    handledWhileStopped' = handledWhileStopped,
  }

  // The child's adapter adapts a message, which the behavior handles; a
  // stopped child's message goes to dead letters.
  action tellAdapted: bool = all {
    status != Absent,
    handled' = if (status == Running) handled.append("adapted") else handled,
    status' = status,
    starts' = starts,
    consulted' = consulted,
    signals' = signals,
    origin' = origin,
    mode' = mode,
    failures' = failures,
    handledWhileStopped' = handledWhileStopped,
  }

  // One failure to adapt, followed by any adapted message already queued
  // behind it, then any message the signal handler sent to itself.
  action deliverFailure(failure: str, queuedBehind: bool): bool = {
    val delivered = status == Running
    val keeps = delivered and survives(mode)
    val reentered = if (keeps and mode == Reenters) ["reentered"] else []
    val behind = if (queuedBehind and keeps) ["adapted"] else []
    all {
      status != Absent,
      Failures.contains(failure),
      signals' = if (delivered) signals.append(signalOf(failure)) else signals,
      failures' = if (delivered) failures + 1 else failures,
      status' = if (delivered and not(survives(mode))) Stopped else status,
      consulted' = (consulted or (delivered and not(survives(mode)) and failsToParent(origin))),
      handled' = handled.concat(behind).concat(reentered),
      handledWhileStopped' = handledWhileStopped + (if (behind.length() > 0 and not(keeps)) 1 else 0),
      starts' = starts,
      origin' = origin,
      mode' = mode,
    }
  }

  action failAdapting(failure: str): bool = deliverFailure(failure, false)

  // The adapter fails on one message and adapts the next one, queued behind.
  action failThenTell: bool = deliverFailure(AdapterFails, true)

  // The adapter reference is dropped right after it is told; the failure
  // still reaches the behavior.
  action failThroughDroppedRef: bool = deliverFailure(AdapterFails, false)

  action step = any {
    nondet from = Origins.oneOf()
    nondet behaving = Modes.oneOf()
    spawn(from, behaving),
    tellAdapted,
    nondet failure = Failures.oneOf()
    failAdapting(failure),
    failThenTell,
    failThroughDroppedRef,
  }

  // A child started through the adapter never fails to its classic parent.
  val adaptedNeverConsultsParent = consulted implies origin == FromTyped

  // A behavior that leaves the signal unhandled stops at its first failure;
  // one that handles it keeps running.
  val defaultStopsOnFailure = (mode == Default and failures > 0) implies status == Stopped
  val handlingKeepsRunning = (status != Absent and survives(mode)) implies status == Running

  // The child restarts nowhere in this contract: no failure restarts it.
  val neverRestarted = starts <= 1

  // Every failure delivered is a signal the behavior saw.
  val everyFailureSignalled = signals.length() == failures

  // A stopped child handles nothing more.
  val nothingHandledWhileStopped = handledWhileStopped == 0

  val invariant = and {
    adaptedNeverConsultsParent,
    defaultStopsOnFailure,
    handlingKeepsRunning,
    neverRestarted,
    everyFailureSignalled,
    nothingHandledWhileStopped,
  }

  run namedChildStopsWithoutParentTest =
    init
      .then(spawn(Named, Default))
      .then(tellAdapted)
      .then(failAdapting(AdapterFails))
      .then(tellAdapted)
      .expect(status == Stopped and not(consulted) and starts == 1)

  run anonymousChildStopsWithoutParentTest =
    init
      .then(spawn(Anonymous, Default))
      .then(failThenTell)
      .then(tellAdapted)
      .expect(status == Stopped and not(consulted) and handled == [])

  run wrongTypeStopsNamedChildTest =
    init
      .then(spawn(Named, Default))
      .then(failAdapting(WrongType))
      .expect(status == Stopped and not(consulted))

  run wrongTypeStopsAnonymousChildTest =
    init
      .then(spawn(Anonymous, Default))
      .then(failAdapting(WrongType))
      .expect(status == Stopped and not(consulted))

  run typedParentStopsUnsupervisedChildTest =
    init
      .then(spawn(FromTyped, Default))
      .then(failAdapting(AdapterFails))
      .expect(status == Stopped and consulted)

  run handledFailureKeepsChildRunningTest =
    init
      .then(spawn(Named, Handles))
      .then(failThenTell)
      .then(failAdapting(WrongType))
      .then(tellAdapted)
      .expect(status == Running and handled == ["adapted", "adapted"] and signals.length() == 2)

  run reenteringHandlerTellsItselfTest =
    init
      .then(spawn(Anonymous, Reenters))
      .then(failThroughDroppedRef)
      .then(tellAdapted)
      .expect(status == Running and handled == ["reentered", "adapted"])

  run queuedAdaptedPrecedesReenteredTest =
    init
      .then(spawn(Named, Reenters))
      .then(failThenTell)
      .expect(status == Running and handled == ["adapted", "reentered"])

  run droppedRefStillSignalsTest =
    init
      .then(spawn(Named, Default))
      .then(failThroughDroppedRef)
      .expect(status == Stopped and signals == ["MessageAdaptionFailure(adapter)"])
}
