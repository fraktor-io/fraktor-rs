// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// The failure to adapt a message (#2316, #2793), modeling the contract of Pekko v2.0.0:
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:119-121`
//   (`aroundReceive`: a message of another type fails directly inside message
//   handling, NOT as `Signal::MessageAdaptionFailure`)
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
// another type sent to the child fails directly under supervision without
// emitting `MessageAdaptionFailure`, so even a behavior that handles
// `MessageAdaptionFailure` stops on a wrong-type message.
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
  var adapterFailures: int
  var wrongTypeFailures: int
  var handledWhileStopped: int
  // Mutant selector for quint-connect negative controls.
  var broken: str

  pure def survivesAdapterFailure(m: str): bool = m != Default

  // Whether a failure the behavior leaves unhandled reaches the parent: only
  // a child a typed parent started is not supervised through the adapter.
  pure def failsToParent(o: str, b: str): bool =
    o == FromTyped or (b == "namedFailsToParent" and o == Named)

  action initWith(b: str): bool = all {
    status' = Absent,
    starts' = 0,
    consulted' = false,
    handled' = [],
    signals' = [],
    origin' = NoOrigin,
    mode' = Default,
    adapterFailures' = 0,
    wrongTypeFailures' = 0,
    handledWhileStopped' = 0,
    broken' = b,
  }

  action init = initWith("none")
  action initNamedFailsToParent = initWith("namedFailsToParent")
  action initFailureSkipsBehavior = initWith("failureSkipsBehavior")
  action initHandlesBehindStopped = initWith("handlesBehindStopped")
  action initWrongTypeSignalsAdaptionFailure = initWith("wrongTypeSignalsAdaptionFailure")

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
    adapterFailures' = adapterFailures,
    wrongTypeFailures' = wrongTypeFailures,
    handledWhileStopped' = handledWhileStopped,
    broken' = broken,
  }

  action spawnAnonymousDefault = spawn(Anonymous, Default)
  action spawnNamedDefault = spawn(Named, Default)
  action spawnFromTypedDefault = spawn(FromTyped, Default)
  action spawnNamedHandles = spawn(Named, Handles)
  action spawnAnonymousReenters = spawn(Anonymous, Reenters)
  action spawnNamedReenters = spawn(Named, Reenters)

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
    adapterFailures' = adapterFailures,
    wrongTypeFailures' = wrongTypeFailures,
    handledWhileStopped' = handledWhileStopped,
    broken' = broken,
  }

  // One failure to adapt (or a wrong-type message), followed by any adapted
  // message already queued behind it, then any message the signal handler sent
  // to itself.
  action deliverFailure(failure: str, queuedBehind: bool): bool = {
    val delivered = status == Running
    val isAdapter = failure == AdapterFails
    val wrongAsAdaption = not(isAdapter) and broken == "wrongTypeSignalsAdaptionFailure"
    val emitsSignal = delivered and ((isAdapter and broken != "failureSkipsBehavior") or wrongAsAdaption)
    val signalLabel = if (isAdapter) "MessageAdaptionFailure(adapter)" else "MessageAdaptionFailure(wrong-type)"
    val keeps = delivered and (isAdapter or wrongAsAdaption) and survivesAdapterFailure(mode)
    val reentered = if (keeps and mode == Reenters) ["reentered"] else []
    val behind =
      if (queuedBehind and (keeps or (delivered and broken == "handlesBehindStopped"))) ["adapted"]
      else []
    all {
      status != Absent,
      Failures.contains(failure),
      signals' = if (emitsSignal) signals.append(signalLabel) else signals,
      adapterFailures' = if (delivered and isAdapter) adapterFailures + 1 else adapterFailures,
      wrongTypeFailures' = if (delivered and not(isAdapter)) wrongTypeFailures + 1 else wrongTypeFailures,
      status' = if (delivered and not(keeps)) Stopped else status,
      consulted' = (consulted or (delivered and not(keeps) and failsToParent(origin, broken))),
      handled' = handled.concat(behind).concat(reentered),
      handledWhileStopped' = handledWhileStopped + (if (behind.length() > 0 and not(keeps)) 1 else 0),
      starts' = starts,
      origin' = origin,
      mode' = mode,
      broken' = broken,
    }
  }

  action failAdapting(failure: str): bool = deliverFailure(failure, false)
  action failAdapter = failAdapting(AdapterFails)
  action failWrongType = failAdapting(WrongType)

  // The adapter fails on one message and adapts the next one, queued behind.
  action failThenTell: bool = deliverFailure(AdapterFails, true)

  // The adapter reference is dropped right after it is told; the failure
  // still reaches the behavior.
  action failThroughDroppedRef: bool = deliverFailure(AdapterFails, false)

  action step = any {
    spawnAnonymousDefault,
    spawnNamedDefault,
    spawnFromTypedDefault,
    spawnNamedHandles,
    spawnAnonymousReenters,
    spawnNamedReenters,
    tellAdapted,
    failAdapter,
    failWrongType,
    failThenTell,
    failThroughDroppedRef,
  }

  // A child started through the adapter never fails to its classic parent.
  val adaptedNeverConsultsParent = consulted implies origin == FromTyped

  // A behavior that leaves the signal unhandled stops at its first failure;
  // one that handles it keeps running until a wrong-type message arrives.
  val defaultStopsOnFailure = (mode == Default and (adapterFailures + wrongTypeFailures) > 0) implies status == Stopped
  val handlingKeepsRunningOnAdapterFailure =
    (status != Absent and survivesAdapterFailure(mode) and wrongTypeFailures == 0) implies status == Running
  val wrongTypeAlwaysStops = (wrongTypeFailures > 0) implies status == Stopped

  // The child restarts nowhere in this contract: no failure restarts it.
  val neverRestarted = starts <= 1

  // Every adapter failure delivered is a MessageAdaptionFailure signal; a
  // wrong-type message never emits MessageAdaptionFailure.
  val everyAdapterFailureSignalled = signals.length() == adapterFailures
  val wrongTypeNeverSignalled =
    signals.indices().forall(i => signals[i] == "MessageAdaptionFailure(adapter)")

  // A stopped child handles nothing more.
  val nothingHandledWhileStopped = handledWhileStopped == 0

  val invariant = and {
    adaptedNeverConsultsParent,
    defaultStopsOnFailure,
    handlingKeepsRunningOnAdapterFailure,
    wrongTypeAlwaysStops,
    neverRestarted,
    everyAdapterFailureSignalled,
    wrongTypeNeverSignalled,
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
      .expect(status == Stopped and not(consulted) and signals == [])

  run wrongTypeStopsAnonymousChildTest =
    init
      .then(spawn(Anonymous, Default))
      .then(failAdapting(WrongType))
      .expect(status == Stopped and not(consulted) and signals == [])

  run typedParentStopsUnsupervisedChildTest =
    init
      .then(spawn(FromTyped, Default))
      .then(failAdapting(AdapterFails))
      .expect(status == Stopped and consulted)

  run handledFailureStopsOnWrongTypeTest =
    init
      .then(spawn(Named, Handles))
      .then(failThenTell)
      .then(failAdapting(WrongType))
      .then(tellAdapted)
      .expect(status == Stopped and not(consulted) and handled == ["adapted"] and signals == ["MessageAdaptionFailure(adapter)"])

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
