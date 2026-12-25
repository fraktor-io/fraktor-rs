// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Copyright (c) 2026 fraktor-rs contributors
//
// Contract of a panic that leaves the run of an actor on the calling-thread
// dispatcher (#2658). Pekko v2.0.0:
// - testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:258-338
//   (`runQueue` gives the lock back in its `finally`, and the error reaches the sender)
// - actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-898,926-927
//   (only the threads that the system made end it after a fatal error)
module calling_thread_sender_panic {
  type Sender = Nobody | ExternalSender | SystemActor

  var systemOpen: bool
  // Whether a send from another thread finds the lock of the actor taken.
  var lockHeld: bool
  var panicReachedSender: bool
  // How many messages the actor has handled without a panic.
  var handled: int
  var lastSender: Sender

  action init: bool = all {
    systemOpen' = true,
    lockHeld' = false,
    panicReachedSender' = false,
    handled' = 0,
    lastSender' = Nobody,
  }

  // A thread outside every run of the system sends the message that panics.
  action panicFromExternalSender: bool = all {
    systemOpen,
    not(lockHeld),
    systemOpen' = true,
    lockHeld' = false,
    panicReachedSender' = true,
    handled' = handled,
    lastSender' = ExternalSender,
  }

  // An actor in a run of the system sends it.
  action panicFromSystemActor: bool = all {
    systemOpen,
    not(lockHeld),
    systemOpen' = false,
    lockHeld' = false,
    panicReachedSender' = true,
    handled' = handled,
    lastSender' = SystemActor,
  }

  // Another thread sends a message that the actor handles.
  action sendAfterRecovery: bool = all {
    systemOpen,
    not(lockHeld),
    handled < 4,
    systemOpen' = systemOpen,
    lockHeld' = lockHeld,
    panicReachedSender' = false,
    handled' = handled + 1,
    lastSender' = Nobody,
  }

  action stayClosed: bool = all {
    not(systemOpen),
    systemOpen' = systemOpen,
    lockHeld' = lockHeld,
    panicReachedSender' = panicReachedSender,
    handled' = handled,
    lastSender' = lastSender,
  }

  action step = any {
    panicFromExternalSender,
    panicFromSystemActor,
    sendAfterRecovery,
    stayClosed,
  }

  // The broken versions of the negative controls.
  action mutantExternalPanicClosesSystem: bool = all {
    systemOpen,
    not(lockHeld),
    systemOpen' = false,
    lockHeld' = false,
    panicReachedSender' = true,
    handled' = handled,
    lastSender' = ExternalSender,
  }

  action mutantPanicKeepsLock: bool = all {
    systemOpen,
    not(lockHeld),
    systemOpen' = true,
    lockHeld' = true,
    panicReachedSender' = true,
    handled' = handled,
    lastSender' = ExternalSender,
  }

  action mutantSystemRunPanicLeavesSystemOpen: bool = all {
    systemOpen,
    not(lockHeld),
    systemOpen' = true,
    lockHeld' = false,
    panicReachedSender' = true,
    handled' = handled,
    lastSender' = SystemActor,
  }

  // The steps of the negative controls.
  action stepMutantExternalPanicClosesSystem = any { step, mutantExternalPanicClosesSystem }
  action stepMutantPanicKeepsLock = any { step, mutantPanicKeepsLock }
  action stepMutantSystemRunPanicLeavesSystemOpen = any { step, mutantSystemRunPanicLeavesSystemOpen }

  val lockNeverLeaks = not(lockHeld)
  val externalPanicKeepsSystemOpen = lastSender == ExternalSender implies systemOpen
  val systemRunPanicClosesSystem = lastSender == SystemActor implies not(systemOpen)

  val invariant = all {
    lockNeverLeaks,
    externalPanicKeepsSystemOpen,
    systemRunPanicClosesSystem,
  }

  run externalPanicLeavesSystemOpenTest =
    init
      .then(panicFromExternalSender).expect(systemOpen and invariant)
      .then(sendAfterRecovery).expect(handled == 1 and invariant)
      .then(panicFromSystemActor).expect(not(systemOpen) and invariant)

  run mutantExternalPanicClosesSystemTest = init.then(mutantExternalPanicClosesSystem).expect(not(invariant))
  run mutantPanicKeepsLockTest = init.then(mutantPanicKeepsLock).expect(not(invariant))
  run mutantSystemRunPanicLeavesSystemOpenTest = init.then(mutantSystemRunPanicLeavesSystemOpen).expect(not(invariant))
}
