// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Copyright (c) 2026 fraktor-rs contributors
//
// Clean-room model of a panic leaving a calling-thread actor run depending on
// whether the sender is an external thread (outside every system run) or an
// actor inside a system run (#2658; Pekko v2.0.0
// `testkit/CallingThreadDispatcher.scala:258-338`,
// `actor/ActorSystem.scala:875-898,926-927`).
module calling_thread_sender_panic {
  type Context = ExternalSender | SystemActor

  var systemOpen: bool
  var lockHeld: bool
  var panicReachedSender: bool
  var lastContext: Option[Context]

  type Option[a] = None | Some(a)

  action init = all {
    systemOpen' = true,
    lockHeld' = false,
    panicReachedSender' = false,
    lastContext' = None,
  }

  action panicFrom(ctx: Context): bool = all {
    systemOpen,
    not(lockHeld),
    systemOpen' = (ctx == ExternalSender),
    lockHeld' = false,
    panicReachedSender' = true,
    lastContext' = Some(ctx),
  }

  action sendAfterRecovery: bool = all {
    systemOpen,
    not(lockHeld),
    systemOpen' = true,
    lockHeld' = false,
    panicReachedSender' = false,
    lastContext' = lastContext,
  }

  action panicFromExternalSender: bool = panicFrom(ExternalSender)

  action panicFromSystemActor: bool = panicFrom(SystemActor)

  action step = any {
    panicFromExternalSender,
    panicFromSystemActor,
    sendAfterRecovery,
  }

  val lockNeverLeaks = not(lockHeld)

  val externalPanicKeepsSystemOpen =
    lastContext == Some(ExternalSender) implies systemOpen

  val systemRunPanicClosesSystem =
    lastContext == Some(SystemActor) implies not(systemOpen)

  val invariant = all {
    lockNeverLeaks,
    externalPanicKeepsSystemOpen,
    systemRunPanicClosesSystem,
  }

  run externalPanicLeavesSystemOpenTest =
    init
      .then(panicFrom(ExternalSender)).expect(systemOpen and not(lockHeld) and panicReachedSender and invariant)
      .then(sendAfterRecovery).expect(systemOpen and not(lockHeld) and invariant)
      .then(panicFrom(SystemActor)).expect(not(systemOpen) and not(lockHeld) and invariant)
}
