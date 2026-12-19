// -*- mode: Bluespec; -*-
// spec-kind: impl
// SPDX-License-Identifier: Apache-2.0
//
// What a thread pool dispatcher reports to its interceptor about one actor
// (#1750): the attach and detach of the actor, each message sent to it, the
// suspends and resumes of its mailbox, and the messages it processes.
//
// Written from Pekko v2.0.0 alone (clean room):
// - `dispatch/AbstractDispatcher.scala:196-206`: `attach` registers the
//   actor, `detach` unregisters it. `ActorCell.scala` detaches once, in
//   `finishTerminate` (`dungeon/FaultHandling.scala:247-262`), however many
//   times the actor was asked to stop.
// - `dispatch/Dispatcher.scala:80-84`: `dispatch` enqueues every message
//   sent to the actor, suspended or not.
// - `dispatch/AbstractDispatcher.scala:319-332`: `suspend` and `resume` of
//   the mailbox; `dispatch/Mailbox.scala` keeps a suspend count and
//   processes no message while it is above zero.
// - `dungeon/FaultHandling.scala:124-150`: `faultSuspend` and `faultResume`
//   suspend and resume the mailbox for the `Suspend` and `Resume` system
//   messages.
// - `actor-tests/.../dispatch/ActorModelSpec.scala:127-174`: the
//   interceptor counts `suspend` before the mailbox suspends and `resume`
//   after it resumes, and asserts that `register` and `unregister` happen
//   once (`:155`, `:160`); `:360-382` and `:500-507` are the cases.
//
// Rust-specific abnormal transitions (docs/guides/testing-and-verification.md 4.1):
// - in-flight / deferred callback: `deliverStart` dequeues one message into
//   `inFlight` before `deliverFinish` completes it; `installCell` installs the
//   cell before `enterRegister` invokes `register(actor)` and `exitRegister`
//   returns.
// - unrun Drop: `dropMailbox` drops a bound mailbox without calling `close()`,
//   discarding queued messages and still reporting `unregister` once.
// - callback re-entry: `send` may run while `inRegister` is true (a `register`
//   hook calling `actor.tell(...)`), and `stop` may run while `inFlight > 0`
//   (stopping from inside `receive`) or twice (`DoubleStop`).
//
// Broken modes, each the negative control of one invariant:
// - `doubleUnregister`: every stop detaches the actor (`unregisteredOnce`).
// - `skipSuspended`: a message sent to a suspended actor is not dispatched
//   through the interceptor (`everySendDispatched`).
// - `processWhileSuspended`: a run processes messages while the mailbox is
//   suspended (`noProcessWhileSuspended`).
// - `registerBeforeCell`: `register` runs before `cellInstalled`, so a send
//   from `register` lets a worker start delivery on an empty cell slot
//   (`noDeliverBeforeCell`).
// - `dropSkipsUnregister`: dropping a bound mailbox without `close()` skips
//   `unregister` (`unregisteredOnce`).
// - `unregisterDuringRegister`: closing the mailbox while `register` is still
//   running fires `unregister` immediately before `register` returns
//   (`noUnregisterBeforeRegisterEnds`).
// - `failedSpawnUnregisters`: closing an attached mailbox before `register`
//   ever starts (`Pending -> ClosedBeforeRegister`) erroneously fires
//   `unregister` (`unregisteredOnce`).
// - `closeBeforeRegisterSkipsUnregister`: starting `register` on an already
//   closed mailbox (`ClosedBeforeRegister`) fails to defer `unregister` into
//   `UnregisterPending`, skipping `unregister` on `exitRegister`
//   (`unregisteredOnce`).
module dispatcher_interceptor {
  pure val MAX_SENDS = 2
  pure val MAX_SUSPENDS = 2

  var mode: str
  var cellInstalled: bool
  var inRegister: bool
  var unregisterPending: bool
  var spawned: bool
  var closed: bool
  var suspendCount: int
  var queued: int
  var inFlight: int
  var sends: int
  var registers: int
  var unregisters: int
  var received: int
  var processed: int
  var suspensions: int
  var resumes: int
  var badProcess: bool
  var badEmptyCell: bool
  var badUnregisterOrder: bool

  action initWith(m: str): bool = all {
    mode' = m,
    cellInstalled' = false,
    inRegister' = false,
    unregisterPending' = false,
    spawned' = false,
    closed' = false,
    suspendCount' = 0,
    queued' = 0,
    inFlight' = 0,
    sends' = 0,
    registers' = 0,
    unregisters' = 0,
    received' = 0,
    processed' = 0,
    suspensions' = 0,
    resumes' = 0,
    badProcess' = false,
    badEmptyCell' = false,
    badUnregisterOrder' = false,
  }

  action init = initWith("fixed")
  action initDoubleUnregister = initWith("doubleUnregister")
  action initSkipSuspended = initWith("skipSuspended")
  action initProcessWhileSuspended = initWith("processWhileSuspended")
  action initRegisterBeforeCell = initWith("registerBeforeCell")
  action initDropSkipsUnregister = initWith("dropSkipsUnregister")
  action initUnregisterDuringRegister = initWith("unregisterDuringRegister")
  action initFailedSpawnUnregisters = initWith("failedSpawnUnregisters")
  action initCloseBeforeRegisterSkipsUnregister = initWith("closeBeforeRegisterSkipsUnregister")

  // `install_actor` puts the cell and `Create` into the mailbox before
  // `bind_actor` calls `interceptor.register`.
  action installCell = all {
    not(cellInstalled),
    not(closed),
    cellInstalled' = true,
    mode' = mode,
    inRegister' = inRegister,
    spawned' = spawned,
    closed' = closed,
    suspendCount' = suspendCount,
    queued' = queued,
    inFlight' = inFlight,
    sends' = sends,
    registers' = registers,
    unregisters' = unregisters,
    received' = received,
    processed' = processed,
    suspensions' = suspensions,
    resumes' = resumes,
    badProcess' = badProcess,
    badEmptyCell' = badEmptyCell,
    unregisterPending' = unregisterPending,
    badUnregisterOrder' = badUnregisterOrder,
  }

  // `notify_registered`: enters `interceptor.register(actor)`. In `fixed` mode
  // this requires `cellInstalled` so re-entrant sends from `register` cannot
  // hit an empty cell slot. If the mailbox was already closed before `register`
  // started (`ClosedBeforeRegister`), `fixed` mode transitions to
  // `UnregisterPending` so `exitRegister` delivers `unregister` after `register`.
  action enterRegister = all {
    not(spawned),
    not(inRegister),
    cellInstalled or mode == "registerBeforeCell",
    spawned' = true,
    inRegister' = true,
    registers' = registers + 1,
    unregisterPending' =
      if (closed and mode != "closeBeforeRegisterSkipsUnregister") true
      else unregisterPending,
    mode' = mode,
    cellInstalled' = cellInstalled,
    closed' = closed,
    suspendCount' = suspendCount,
    queued' = queued,
    inFlight' = inFlight,
    sends' = sends,
    unregisters' = unregisters,
    received' = received,
    processed' = processed,
    suspensions' = suspensions,
    resumes' = resumes,
    badProcess' = badProcess,
    badEmptyCell' = badEmptyCell,
    badUnregisterOrder' = badUnregisterOrder,
  }

  // `interceptor.register(actor)` returns. If a concurrent `close` deferred
  // `unregister` while `inRegister` was true, `finish_register` reports
  // `unregister` now (`ObserverLifecycle::finish_register`).
  action exitRegister = all {
    inRegister,
    inRegister' = false,
    unregisterPending' = false,
    unregisters' = if (unregisterPending) unregisters + 1 else unregisters,
    mode' = mode,
    cellInstalled' = cellInstalled,
    spawned' = spawned,
    closed' = closed,
    suspendCount' = suspendCount,
    queued' = queued,
    inFlight' = inFlight,
    sends' = sends,
    registers' = registers,
    received' = received,
    processed' = processed,
    suspensions' = suspensions,
    resumes' = resumes,
    badProcess' = badProcess,
    badEmptyCell' = badEmptyCell,
    badUnregisterOrder' = badUnregisterOrder,
  }

  // `actor ! message`: `dispatch`, then the mailbox, or dead letters once
  // the actor stopped. Allowed while `inRegister` (re-entrant send from
  // `register`) and while `inFlight > 0`.
  action send = all {
    spawned,
    sends < MAX_SENDS,
    sends' = sends + 1,
    received' = if (mode == "skipSuspended" and suspendCount > 0) received else received + 1,
    queued' = if (closed) queued else queued + 1,
    mode' = mode,
    cellInstalled' = cellInstalled,
    inRegister' = inRegister,
    spawned' = spawned,
    closed' = closed,
    suspendCount' = suspendCount,
    inFlight' = inFlight,
    registers' = registers,
    unregisters' = unregisters,
    processed' = processed,
    suspensions' = suspensions,
    resumes' = resumes,
    badProcess' = badProcess,
    badEmptyCell' = badEmptyCell,
    unregisterPending' = unregisterPending,
    badUnregisterOrder' = badUnregisterOrder,
  }

  // A worker dequeues one message to begin processing it (`inFlight` = 1).
  action deliverStart = all {
    spawned,
    not(closed),
    queued > 0,
    inFlight == 0,
    suspendCount == 0 or mode == "processWhileSuspended",
    queued' = queued - 1,
    inFlight' = 1,
    badProcess' = (badProcess or suspendCount > 0),
    badEmptyCell' = (badEmptyCell or not(cellInstalled)),
    mode' = mode,
    cellInstalled' = cellInstalled,
    inRegister' = inRegister,
    spawned' = spawned,
    closed' = closed,
    suspendCount' = suspendCount,
    sends' = sends,
    registers' = registers,
    unregisters' = unregisters,
    received' = received,
    processed' = processed,
    suspensions' = suspensions,
    resumes' = resumes,
    unregisterPending' = unregisterPending,
    badUnregisterOrder' = badUnregisterOrder,
  }

  // The in-flight message finishes processing.
  action deliverFinish = all {
    inFlight > 0,
    inFlight' = inFlight - 1,
    processed' = processed + 1,
    mode' = mode,
    cellInstalled' = cellInstalled,
    inRegister' = inRegister,
    spawned' = spawned,
    closed' = closed,
    suspendCount' = suspendCount,
    queued' = queued,
    sends' = sends,
    registers' = registers,
    unregisters' = unregisters,
    received' = received,
    suspensions' = suspensions,
    resumes' = resumes,
    badProcess' = badProcess,
    badEmptyCell' = badEmptyCell,
    unregisterPending' = unregisterPending,
    badUnregisterOrder' = badUnregisterOrder,
  }

  // The `Suspend` system message: `faultSuspend` counts the suspend, then
  // suspends the mailbox.
  action suspend = all {
    spawned,
    not(inRegister),
    not(closed),
    inFlight == 0,
    suspendCount < MAX_SUSPENDS,
    suspendCount' = suspendCount + 1,
    suspensions' = suspensions + 1,
    mode' = mode,
    cellInstalled' = cellInstalled,
    inRegister' = inRegister,
    spawned' = spawned,
    closed' = closed,
    queued' = queued,
    inFlight' = inFlight,
    sends' = sends,
    registers' = registers,
    unregisters' = unregisters,
    received' = received,
    processed' = processed,
    resumes' = resumes,
    badProcess' = badProcess,
    badEmptyCell' = badEmptyCell,
    unregisterPending' = unregisterPending,
    badUnregisterOrder' = badUnregisterOrder,
  }

  // The `Resume(null)` system message: `faultResume` resumes the mailbox and
  // counts the resume. If `suspendCount` reaches 0 with a queued message, the
  // same run immediately dequeues one message into `inFlight`.
  action resume = all {
    spawned,
    not(inRegister),
    not(closed),
    inFlight == 0,
    suspendCount > 0,
    val left = suspendCount - 1
    val startsNow = left == 0 and queued > 0
    all {
      suspendCount' = left,
      resumes' = resumes + 1,
      queued' = if (startsNow) queued - 1 else queued,
      inFlight' = if (startsNow) 1 else inFlight,
    },
    mode' = mode,
    cellInstalled' = cellInstalled,
    inRegister' = inRegister,
    spawned' = spawned,
    closed' = closed,
    sends' = sends,
    registers' = registers,
    unregisters' = unregisters,
    received' = received,
    processed' = processed,
    suspensions' = suspensions,
    badProcess' = badProcess,
    badEmptyCell' = badEmptyCell,
    unregisterPending' = unregisterPending,
    badUnregisterOrder' = badUnregisterOrder,
  }

  // `context.stop(self)` or `system.stop(actor)`, or closing an attached
  // mailbox after cell/entry publication before `register` starts (`Pending ->
  // ClosedBeforeRegister`): if `not(spawned)`, `fixed` mode records `closed`
  // without firing `unregister` (so a failed spawn stays silent, and a later
  // `enterRegister` transitions `ClosedBeforeRegister -> UnregisterPending`).
  // If `stop` arrives while `inRegister` is true, `fixed` mode defers
  // `unregister` into `unregisterPending` until `exitRegister` finishes.
  action stop = all {
    spawned or cellInstalled,
    closed' = true,
    queued' = 0,
    unregisters' =
      if (not(spawned))
        if (not(closed) and mode == "failedSpawnUnregisters") unregisters + 1 else unregisters
      else if (inRegister)
        if (mode == "unregisterDuringRegister" and not(closed)) unregisters + 1 else unregisters
      else if (not(closed) or mode == "doubleUnregister") unregisters + 1
      else unregisters,
    unregisterPending' =
      if (spawned and inRegister and not(closed) and mode != "unregisterDuringRegister") true
      else unregisterPending,
    badUnregisterOrder' =
      (badUnregisterOrder or (spawned and inRegister and not(closed) and mode == "unregisterDuringRegister")),
    mode' = mode,
    cellInstalled' = cellInstalled,
    inRegister' = inRegister,
    spawned' = spawned,
    suspendCount' = suspendCount,
    inFlight' = inFlight,
    sends' = sends,
    registers' = registers,
    received' = received,
    processed' = processed,
    suspensions' = suspensions,
    resumes' = resumes,
    badProcess' = badProcess,
    badEmptyCell' = badEmptyCell,
  }

  // A bound mailbox dropped without calling `close()` (unrun Drop): queued
  // messages are discarded and `DispatcherObserver::drop` still reports
  // `unregister` once.
  action dropMailbox = all {
    spawned,
    not(inRegister),
    not(closed),
    inFlight == 0,
    closed' = true,
    queued' = 0,
    unregisters' = if (mode == "dropSkipsUnregister") unregisters else unregisters + 1,
    mode' = mode,
    cellInstalled' = cellInstalled,
    inRegister' = inRegister,
    spawned' = spawned,
    suspendCount' = suspendCount,
    inFlight' = inFlight,
    sends' = sends,
    registers' = registers,
    received' = received,
    processed' = processed,
    suspensions' = suspensions,
    resumes' = resumes,
    badProcess' = badProcess,
    badEmptyCell' = badEmptyCell,
    unregisterPending' = unregisterPending,
    badUnregisterOrder' = badUnregisterOrder,
  }

  action step = any {
    installCell,
    enterRegister,
    exitRegister,
    send,
    deliverStart,
    deliverFinish,
    suspend,
    resume,
    stop,
    dropMailbox,
  }

  // `register` happens once, when the actor attaches (`ActorModelSpec:155`).
  val registeredOnce: bool = registers == (if (spawned) 1 else 0)

  // `unregister` happens once, when a registered actor stops (once `register`
  // finishes) or its bound mailbox drops. A mailbox closed before `register`
  // ever starts (`not(spawned)`) reports 0 unregisters.
  val unregisteredOnce: bool = unregisters == (if (spawned and closed and not(unregisterPending)) 1 else 0)

  // Every message sent to the actor goes through `dispatch`, suspended or not.
  val everySendDispatched: bool = received == sends

  // No message is processed while the mailbox is suspended.
  val noProcessWhileSuspended: bool = not(badProcess)

  // No worker begins delivery before the cell is installed in the mailbox.
  val noDeliverBeforeCell: bool = not(badEmptyCell)

  // `unregister` never fires while `register` is still running.
  val noUnregisterBeforeRegisterEnds: bool = not(badUnregisterOrder)

  // The suspends and resumes counted are those the mailbox took.
  val suspendsBalance: bool = suspensions - resumes == suspendCount

  val invariant: bool = all {
    registeredOnce,
    unregisteredOnce,
    everySendDispatched,
    noProcessWhileSuspended,
    noDeliverBeforeCell,
    noUnregisterBeforeRegisterEnds,
    suspendsBalance,
    processed + inFlight <= received,
    suspendCount >= 0,
    inFlight >= 0,
  }

  // "not process messages for a suspended actor" (ActorModelSpec:360-382).
  run suspendedActorTest =
    init.then(installCell).then(enterRegister).then(exitRegister).then(suspend).then(send)
      .expect(received == 1 and processed == 0 and suspensions == 1 and invariant)
      .then(resume)
      .expect(inFlight == 1 and resumes == 1 and invariant)
      .then(deliverFinish)
      .expect(processed == 1 and inFlight == 0 and invariant)
      .then(stop)
      .expect(registers == 1 and unregisters == 1 and received == 1 and processed == 1 and invariant)

  // A second suspend keeps the mailbox suspended until both are resumed.
  run nestedSuspendTest =
    init.then(installCell).then(enterRegister).then(exitRegister).then(suspend).then(suspend).then(send).then(resume)
      .expect(processed == 0 and suspendCount == 1 and invariant)
      .then(resume)
      .expect(inFlight == 1 and suspendCount == 0 and resumes == 2 and invariant)
      .then(deliverFinish)
      .expect(processed == 1 and inFlight == 0 and invariant)

  // "process messages one at a time": each message is received and processed.
  run processesWhatItReceivesTest =
    init.then(installCell).then(enterRegister).then(exitRegister)
      .then(send).then(deliverStart).then(deliverFinish)
      .then(send).then(deliverStart).then(deliverFinish).then(stop)
      .expect(received == 2 and processed == 2 and unregisters == 1 and invariant)

  // "not double-deregister" (ActorModelSpec:500-507).
  run doubleStopTest =
    init.then(installCell).then(enterRegister).then(exitRegister)
      .then(send).then(deliverStart).then(deliverFinish).then(stop).then(stop)
      .expect(registers == 1 and unregisters == 1 and invariant)

  // A stopped actor's messages are dispatched, then dead-lettered.
  run sendAfterStopTest =
    init.then(installCell).then(enterRegister).then(exitRegister).then(stop).then(send)
      .expect(received == 1 and processed == 0 and unregisters == 1 and invariant)

  // Re-entrant send from `register(actor)` succeeds because `cellInstalled` is
  // already true when `register` runs.
  run reentrantRegisterSendTest =
    init.then(installCell).then(enterRegister).then(send).then(exitRegister)
      .then(deliverStart).then(deliverFinish).then(stop)
      .expect(registers == 1 and received == 1 and processed == 1 and unregisters == 1 and invariant)

  // Dropping a bound mailbox without `close()` discards queued work and still
  // calls `unregister` once.
  run dropUnclosedMailboxTest =
    init.then(installCell).then(enterRegister).then(exitRegister).then(send).then(dropMailbox)
      .expect(registers == 1 and unregisters == 1 and queued == 0 and invariant)

  // Concurrent close while `register` is in flight defers `unregister` until
  // `register` returns, preserving `register -> unregister` ordering.
  run closeDuringRegisterTest =
    init.then(installCell).then(enterRegister).then(stop)
      .expect(registers == 1 and unregisters == 0 and invariant)
      .then(exitRegister)
      .expect(registers == 1 and unregisters == 1 and invariant)

  // Concurrent close after cell/observer publication but before `register`
  // starts (`Pending -> ClosedBeforeRegister -> UnregisterPending -> Done`).
  run closeBeforeRegisterTest =
    init.then(installCell).then(stop)
      .expect(registers == 0 and unregisters == 0 and invariant)
      .then(enterRegister)
      .expect(registers == 1 and unregisters == 0 and invariant)
      .then(exitRegister)
      .expect(registers == 1 and unregisters == 1 and invariant)

  // Failed spawn closes an attached mailbox while `Pending` without ever
  // calling `register`, so neither `register` nor `unregister` fires.
  run failedSpawnCloseTest =
    init.then(installCell).then(stop)
      .expect(registers == 0 and unregisters == 0 and invariant)

  run doubleUnregisterTest =
    initDoubleUnregister.then(installCell).then(enterRegister).then(exitRegister).then(stop).then(stop)
      .expect(not(invariant))

  run skipSuspendedTest =
    initSkipSuspended.then(installCell).then(enterRegister).then(exitRegister).then(suspend).then(send)
      .expect(not(invariant))

  run processWhileSuspendedTest =
    initProcessWhileSuspended.then(installCell).then(enterRegister).then(exitRegister)
      .then(suspend).then(send).then(deliverStart)
      .expect(not(invariant))

  run registerBeforeCellTest =
    initRegisterBeforeCell.then(enterRegister).then(send).then(deliverStart)
      .expect(not(invariant))

  run dropSkipsUnregisterTest =
    initDropSkipsUnregister.then(installCell).then(enterRegister).then(exitRegister).then(dropMailbox)
      .expect(not(invariant))

  run unregisterDuringRegisterTest =
    initUnregisterDuringRegister.then(installCell).then(enterRegister).then(stop)
      .expect(not(invariant))

  run failedSpawnUnregistersTest =
    initFailedSpawnUnregisters.then(installCell).then(stop)
      .expect(not(invariant))

  run closeBeforeRegisterSkipsUnregisterTest =
    initCloseBeforeRegisterSkipsUnregister.then(installCell).then(stop).then(enterRegister).then(exitRegister)
      .expect(not(invariant))
}
