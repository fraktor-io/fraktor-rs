// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint contract for the cleanup that UnfoldResourceSourceAsync leaves behind in postStop
// (#2749).
//
// Pekko v2.0.0, stream/src/main/scala/org/apache/pekko/stream/impl/UnfoldResourceSourceAsync.scala:
// - :123-130 (`postStop`): with a read in flight, `close(resource)` runs when that read has completed.
// - :143-162 (`createResource`): a resource that opens after the stop is closed at once.
//
// Two transitions exist only in Rust. A Scala `Future` completes without a lock that its callback could
// take, and the JVM never drops a waiting one:
// - WakeReadUnderLock: the read wakes its task while it holds the lock that its poll takes.
// - DropSystemWhileReading: the last waker goes with the system, which drops the read. The read is then
//   over, so the resource closes.
//
// Models:
// 1. Cancelling the stage while an async read is pending hands resource cleanup to a detached
//    future on the actor dispatcher. Waking the pending read while holding a shared lock must
//    never re-enter that lock synchronously, and `close(resource)` runs once the read finishes.
// 2. Dropping a non-threaded actor system while the detached cleanup is still waiting on the
//    pending read still invokes `close(resource)` instead of discarding the open resource.
module unfold_resource_detached_cleanup_contract {
  type Action =
    | Init
    | CreateResource
    | StartRead
    | CancelWhileReading
    | WakeReadUnderLock
    | DropSystemWhileReading
    | Idle

  type State = {
    resOpen: bool,
    readPending: bool,
    stageCancelled: bool,
    wakeReentrant: bool,
    closeRan: bool,
  }

  pure val INITIAL: State = {
    resOpen: false,
    readPending: false,
    stageCancelled: false,
    wakeReentrant: false,
    closeRan: false,
  }

  var s: State
  var lastAction: Action

  action init: bool = all {
    s' = INITIAL,
    lastAction' = Init,
  }

  action createResource: bool = all {
    not(s.resOpen),
    not(s.stageCancelled),
    s' = { ...s, resOpen: true },
    lastAction' = CreateResource,
  }

  action startRead: bool = all {
    s.resOpen,
    not(s.readPending),
    not(s.stageCancelled),
    s' = { ...s, readPending: true },
    lastAction' = StartRead,
  }

  action cancelWhileReading: bool = all {
    s.resOpen,
    s.readPending,
    not(s.stageCancelled),
    s' = { ...s, stageCancelled: true },
    lastAction' = CancelWhileReading,
  }

  action wakeReadUnderLock: bool = all {
    s.stageCancelled,
    s.readPending,
    s' = { ...s, readPending: false, wakeReentrant: false, closeRan: true },
    lastAction' = WakeReadUnderLock,
  }

  action dropSystemWhileReading: bool = all {
    s.stageCancelled,
    s.readPending,
    s' = { ...s, readPending: false, closeRan: true },
    lastAction' = DropSystemWhileReading,
  }

  // Nothing is left to do once the stage has stopped and the read is over. The terminal stutter keeps
  // Apalache from reporting that end as a deadlock.
  action idle: bool = all {
    s.stageCancelled,
    not(s.readPending),
    s' = s,
    lastAction' = Idle,
  }

  action step: bool = any {
    createResource,
    startRead,
    cancelWhileReading,
    wakeReadUnderLock,
    dropSystemWhileReading,
    idle,
  }

  val noReentrantWake = not(s.wakeReentrant)
  val cleanupRunsAfterWake = (s.stageCancelled and not(s.readPending)) implies s.closeRan
  val closeOnlyAfterCreate = s.closeRan implies s.resOpen

  val invariant = and {
    noReentrantWake,
    cleanupRunsAfterWake,
    closeOnlyAfterCreate,
  }

  run cancelAndWakeUnderLockClosesWithoutReentrancyTest =
    init
      .then(createResource)
      .then(startRead)
      .then(cancelWhileReading)
      .then(wakeReadUnderLock)
      .expect(invariant and s.closeRan and not(s.wakeReentrant))

  // Witness for BugInlineWakeUnderLockReenters (no intermediate expect so mutant runs through wake).
  run cancelAndWakeUnderLockWitnessTest =
    init.then(createResource).then(startRead).then(cancelWhileReading).then(wakeReadUnderLock)

  run cancelAndSystemDropStillClosesTest =
    init
      .then(createResource)
      .then(startRead)
      .then(cancelWhileReading)
      .then(dropSystemWhileReading)
      .expect(invariant and s.closeRan)

  // Witness for BugDropDiscardsClose (no intermediate expect so mutant runs through drop).
  run cancelAndSystemDropWitnessTest =
    init.then(createResource).then(startRead).then(cancelWhileReading).then(dropSystemWhileReading)

  // The stage has stopped and the read is over after the wake: nothing changes any more.
  run restsAfterTheWakeTest =
    init
      .then(createResource)
      .then(startRead)
      .then(cancelWhileReading)
      .then(wakeReadUnderLock)
      .then(idle)
      .expect(invariant and s.closeRan and not(s.readPending))

  // The stage has stopped and the read is over after the drop: nothing changes any more.
  run restsAfterTheSystemDropTest =
    init
      .then(createResource)
      .then(startRead)
      .then(cancelWhileReading)
      .then(dropSystemWhileReading)
      .then(idle)
      .expect(invariant and s.closeRan and not(s.readPending))
}
